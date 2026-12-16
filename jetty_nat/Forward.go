/*
   Copyright (C) 2026  X140J

   This program is free software: you can redistribute it and/or modify
   it under the terms of the GNU Affero General Public License as published by
   the Free Software Foundation, either version 3 of the License, or
   (at your option) any later version.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU Affero General Public License for more details.

   You should have received a copy of the GNU Affero General Public License
   along with this program.  If not, see <https://www.gnu.org/licenses/>.
*/

package JettyNat

import (
	"context"
	"core/core_grpc"
	"core/jetty_grpc"
	"core/logger"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/quic-go/quic-go"
)

const (
	UDPIdleTimeout = 2 * time.Minute
)

type Forward struct {
	UUID         string
	Target       *Info
	Name         string
	Master       bool
	Info         ForwardInfo
	cancel       context.CancelFunc
	ctx          context.Context
	relayIngress *relayIngress
	relay        bool
	relayClaimed atomic.Bool
}

// forwardLog 标明地址所在节点：RAddr 是监听端入口，LAddr 是目标端服务。
func (f *Forward) forwardLog(event string) string {
	role, listenSide, destinationSide := "目标端", "对端", "本端"
	if f.Master {
		role, listenSide, destinationSide = "监听端", "本端", "对端"
	}
	peer := "未知节点"
	if f.Target != nil {
		if name := f.Target.GetName(); name != "" {
			peer = name
		}
	}
	name, id, proto := f.Name, f.UUID, strings.ToUpper(f.Info.Proto)
	if name == "" {
		name = "未命名"
	}
	if id == "" {
		id = "待分配"
	}
	if proto == "" {
		proto = "未知协议"
	}
	return fmt.Sprintf("[Forward][%s][%s] %s | 名称=%q | 对端=%q | ID=%q | 监听(%s)=%s => 目标(%s)=%s",
		proto, role, event, name, peer, id, listenSide, f.Info.RAddr, destinationSide, f.Info.LAddr)
}

// ToDTO 将包含底层网络监听器的 Forward 实体转换为安全的传输对象
func (f *Forward) ToDTO() *core_grpc.ForwardDTO {
	// 防御性提取绑定的节点名称
	targetName := "Unknown"
	if f.Target != nil {
		targetName = f.Target.Name
	}

	return &core_grpc.ForwardDTO{
		UUID:       []byte(f.UUID),
		Name:       f.Name,
		Master:     f.Master,
		TargetName: targetName,
		LAddr:      f.Info.LAddr,
		RAddr:      f.Info.RAddr,
		Proto:      f.Info.Proto,
	}
}

func (info *Info) StartForward(data *Forward) (string, error) {
	return info.startForward(info.ctx, data)
}

func (info *Info) startForward(ctx context.Context, data *Forward) (string, error) {
	if data == nil || info.ctx == nil || info.grpcClient == nil {
		return "", errors.New("转发参数或节点未初始化")
	}
	if err := info.checkForwardDial(data); err != nil {
		return "", err
	}
	data.ctx, data.cancel = context.WithCancel(info.ctx)
	data.Target = info
	data.UUID = uuid.New().String()
	// 在对端开始接收流量前发布不可变的临时记录。最终地址通过新记录发布，
	// 避免更新地址时与已进入的反向 ForwardStream 竞争。
	pending := &Forward{UUID: data.UUID, Target: info, Name: data.Name, Master: data.Master,
		Info: data.Info, ctx: data.ctx, cancel: data.cancel, relayIngress: data.relayIngress, relay: data.relay}
	info.setForward(pending.UUID, pending)
	defer pending.StopRegistration()
	setupCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	stop := context.AfterFunc(data.ctx, cancel)
	defer stop()
	r, err := info.grpcClient.StartForward(setupCtx, &jetty_grpc.ForwardRequest{Forward: data.ToJtDTO(), ForwardId: data.UUID})
	if err != nil {
		logger.Sugar.Errorf("%s | 原因=%v", data.forwardLog("启用失败"), err)
		data.Stop()
		info.stopRemoteForward(data.UUID)
		return "", err
	}
	if string(r.GetForwardId()) != data.UUID || data.relay && !relayLoopback(r.GetRAddr()) {
		data.Stop()
		info.stopRemoteForward(data.UUID)
		return "", errors.New("对端返回的转发 ID 或中继监听地址无效")
	}

	uid := data.UUID
	if r.RAddr != "" {
		data.Info.RAddr = r.RAddr
	}
	info.forwardSetupMu.Lock()
	if until := info.stoppedForwards[uid]; time.Now().Before(until) {
		data.cancel()
	}
	if err := ctx.Err(); err != nil || data.ctx.Err() != nil {
		info.forwardSetupMu.Unlock()
		data.Stop()
		info.stopRemoteForward(uid)
		if err != nil {
			return "", err
		}
		return "", data.ctx.Err()
	}
	info.setForward(uid, data)
	info.forwardSetupMu.Unlock()
	logger.Sugar.Info(data.forwardLog("已启用"))
	info.forwardWorkers.Add(1)
	go func() {
		defer info.forwardWorkers.Done()
		<-data.ctx.Done()
		data.Stop()
	}()

	return uid, nil
}

func (info *Info) GetOnForwardServer() []*core_grpc.ForwardDTO {
	forwards := info.snapshotForwards()

	list := make([]*core_grpc.ForwardDTO, 0, len(forwards))
	for _, v := range forwards {
		list = append(list, v.ToDTO())
	}

	sort.Slice(list, func(i, j int) bool {
		return list[i].Name < list[j].Name
	})

	return list
}

func (f *Forward) RunCustomer(stream *quic.Stream) error {
	return f.runCustomer(f.context(), stream)
}

func (f *Forward) context() context.Context {
	if f.ctx != nil {
		return f.ctx
	}
	return context.Background()
}

func (f *Forward) runCustomer(ctx context.Context, stream *quic.Stream) error {
	logger.Sugar.Debugf("%s | 流ID=%d", f.forwardLog("接入数据流"), stream.StreamID())
	if err := ctx.Err(); err != nil {
		abortDataStream(stream)
		return err
	}
	dialer := net.Dialer{Timeout: 5 * time.Second}

	if f.Info.Proto == "tcp" {
		rc, err := dialer.DialContext(ctx, "tcp", f.Info.LAddr)
		if err != nil {
			logger.Sugar.Errorf("%s | 流ID=%d | 原因=%v", f.forwardLog("连接目标失败"), stream.StreamID(), err)
			stream.CancelRead(0)
			stream.CancelWrite(0)
			return err
		}
		go f.pipe(stream, rc)

	} else if f.Info.Proto == "udp" {
		rc, err := dialer.DialContext(ctx, "udp", f.Info.LAddr)
		if err != nil {
			logger.Sugar.Errorf("%s | 流ID=%d | 原因=%v", f.forwardLog("连接目标失败"), stream.StreamID(), err)
			stream.CancelRead(0)
			stream.CancelWrite(0)
			return err
		}
		udp := rc.(*net.UDPConn)
		if f.relayIngress == nil {
			go f.runUDPCustomer(stream, udp)
		} else {
			// Associate the exact source endpoint before any QUIC packet reaches the listener.
			unregister := f.relayIngress.register(udp.LocalAddr(), f)
			go func() {
				defer unregister()
				f.runUDPCustomer(stream, udp)
			}()
		}
	} else {
		logger.Sugar.Errorf("%s | 流ID=%d", f.forwardLog("不支持的转发协议"), stream.StreamID())
		stream.CancelRead(0)
		stream.CancelWrite(0)
		return fmt.Errorf("unsupported forwarding protocol: %s", f.Info.Proto)
	}
	return nil
}

func (f *Forward) RunTCPMaster(info *Info, ln net.Listener) {
	logger.Sugar.Debug(f.forwardLog("开始监听"))
	stop := context.AfterFunc(f.ctx, func() { _ = ln.Close() })
	defer stop()
	defer ln.Close()
	defer f.Stop()

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-f.ctx.Done():
				_ = ln.Close()
				return
			default:
				if errors.Is(err, net.ErrClosed) {
					return
				}
				logger.Sugar.Errorf("%s | 原因=%v", f.forwardLog("接受连接失败"), err)
				continue
			}
		}

		go func() {
			closeConn := context.AfterFunc(f.ctx, func() { _ = conn.Close() })
			defer closeConn()
			stream, id, err := info.openDataStream(f.ctx)
			if err != nil {
				logger.Sugar.Errorf("%s | 客户端=%s | 原因=%v", f.forwardLog("创建数据流失败"), conn.RemoteAddr(), err)
				_ = conn.Close()
				return
			}

			req, err := info.grpcClient.ForwardStream(f.ctx, &jetty_grpc.ForwardStreamRequest{StreamID: id, ForwardId: f.UUID})
			if err != nil || req == nil || !req.Success {
				if err == nil {
					err = errors.New("对端未确认数据流")
				}
				logger.Sugar.Errorf("%s | 客户端=%s | 流ID=%d | 原因=%v", f.forwardLog("建立转发会话失败"), conn.RemoteAddr(), id, err)
				_ = conn.Close()
				abortDataStream(stream)
				return
			}

			f.pipe(stream, conn)
		}()
	}
}

func (f *Forward) RunUDPMaster(info *Info, udpLn *net.UDPConn) {
	logger.Sugar.Debug(f.forwardLog("开始监听"))
	buf := make([]byte, 65535)
	var udpSessions sync.Map
	stop := context.AfterFunc(f.ctx, func() { _ = udpLn.Close() })
	defer stop()
	defer udpLn.Close()
	defer f.Stop()
	defer func() {
		udpSessions.Range(func(_, value any) bool {
			s := value.(*quic.Stream)
			s.CancelRead(0)
			s.CancelWrite(0)
			return true
		})
	}()

	for {
		n, clientAddr, err := udpLn.ReadFromUDP(buf)
		if err != nil {
			select {
			case <-f.ctx.Done():
				_ = udpLn.Close()
				return
			default:
				if errors.Is(err, net.ErrClosed) {
					return
				}
				logger.Sugar.Errorf("%s | 原因=%v", f.forwardLog("读取数据报失败"), err)
				continue
			}
		}

		payload := make([]byte, n)
		copy(payload, buf[:n])

		var stream *quic.Stream

		val, ok := udpSessions.Load(clientAddr.String())

		if !ok {
			s, id, err := info.openDataStream(f.ctx)
			if err != nil {
				logger.Sugar.Errorf("%s | 客户端=%s | 原因=%v", f.forwardLog("创建数据流失败"), clientAddr, err)
				continue
			}
			req, err := info.grpcClient.ForwardStream(f.ctx, &jetty_grpc.ForwardStreamRequest{StreamID: id, ForwardId: f.UUID})
			if err != nil || req == nil || !req.Success {
				if err == nil {
					err = errors.New("对端未确认数据流")
				}
				logger.Sugar.Errorf("%s | 客户端=%s | 流ID=%d | 原因=%v", f.forwardLog("建立转发会话失败"), clientAddr, id, err)
				s.CancelRead(0)
				s.CancelWrite(0)
				continue
			}

			stream = s
			udpSessions.Store(clientAddr.String(), stream)
			stopSession := context.AfterFunc(f.ctx, func() { abortDataStream(s) })

			go func(addr *net.UDPAddr, st *quic.Stream) {
				defer stopSession()
				defer udpSessions.CompareAndDelete(addr.String(), st)
				defer st.CancelRead(0)
				defer st.CancelWrite(0)

				for {
					_ = st.SetReadDeadline(time.Now().Add(UDPIdleTimeout))
					data, err := readUdpFrame(st)
					if err != nil {
						return // Stream 关闭或超时
					}
					udpLn.WriteToUDP(data, addr)
				}
			}(clientAddr, stream)

		} else {
			stream = val.(*quic.Stream)
		}

		stream.SetWriteDeadline(time.Now().Add(UDPIdleTimeout))
		if err := writeUdpFrame(stream, payload); err != nil {
			udpSessions.Delete(clientAddr.String())
			stream.CancelRead(0)
			stream.CancelWrite(0)
		}
	}
}

func (f *Forward) runUDPCustomer(stream *quic.Stream, conn *net.UDPConn) {
	stopForward := context.AfterFunc(f.context(), func() {
		_ = conn.Close()
		abortDataStream(stream)
	})
	defer stopForward()
	stop := context.AfterFunc(stream.Context(), func() {
		_ = conn.Close()
		stream.CancelRead(0)
	})
	defer stop()
	defer conn.Close()
	defer stream.CancelRead(0)
	defer stream.CancelWrite(0)
	go func() {
		defer stream.CancelRead(0)
		defer stream.CancelWrite(0)
		buf := make([]byte, 65535)
		for {
			conn.SetReadDeadline(time.Now().Add(UDPIdleTimeout))
			n, err := conn.Read(buf)
			if err != nil {
				return
			}
			stream.SetWriteDeadline(time.Now().Add(UDPIdleTimeout))
			if err := writeUdpFrame(stream, buf[:n]); err != nil {
				return
			}
		}
	}()

	for {
		stream.SetReadDeadline(time.Now().Add(UDPIdleTimeout))
		data, err := readUdpFrame(stream)
		if err != nil {
			return
		}
		if _, err := conn.Write(data); err != nil {
			return
		}
	}
}

func (f *Forward) pipe(a io.ReadWriteCloser, b io.ReadWriteCloser) {
	done := make(chan error, 2)
	copyDirection := func(dst, src io.ReadWriteCloser) {
		_, err := io.Copy(dst, src)
		if err == nil {
			switch conn := dst.(type) {
			case *quic.Stream:
				err = conn.Close() // 发送 FIN，保留已缓冲的数据。
			case interface{ CloseWrite() error }:
				err = conn.CloseWrite()
			default:
				err = dst.Close()
			}
		}
		done <- err
	}
	go copyDirection(a, b)
	go copyDirection(b, a)
	completed, forced := 0, false
	for completed < 2 && !forced {
		select {
		case err := <-done:
			completed++
			forced = err != nil
		case <-f.context().Done():
			forced = true
		}
	}
	for _, conn := range []io.ReadWriteCloser{a, b} {
		if stream, ok := conn.(*quic.Stream); ok {
			if forced {
				abortDataStream(stream)
			}
		} else {
			_ = conn.Close()
		}
	}
	for completed < 2 {
		<-done
		completed++
	}
}

func (f *Forward) Stop() {
	if f.cancel != nil {
		f.cancel()
	}
	f.StopRegistration()
}

func (f *Forward) StopRegistration() {
	if f.Target != nil {
		f.Target.mu.Lock()
		if f.Target.Forwards[f.UUID] == f {
			delete(f.Target.Forwards, f.UUID)
		}
		f.Target.mu.Unlock()
	}
}

func writeUdpFrame(w io.Writer, data []byte) error {
	length := uint16(len(data))
	if err := binary.Write(w, binary.BigEndian, length); err != nil {
		return err
	}
	_, err := w.Write(data)
	return err
}

func readUdpFrame(r io.Reader) ([]byte, error) {
	var length uint16
	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return nil, err
	}
	buf := make([]byte, length)
	_, err := io.ReadFull(r, buf)
	return buf, err
}
