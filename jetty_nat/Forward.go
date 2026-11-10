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
	"sync"
	"time"

	"github.com/quic-go/quic-go"
)

const (
	UDPIdleTimeout = 2 * time.Minute
)

type Forward struct {
	UUID   string
	Target *Info
	Name   string
	Master bool
	Info   ForwardInfo
	cancel context.CancelFunc
	ctx    context.Context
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
	r, err := info.grpcClient.StartForward(ctx, &jetty_grpc.ForwardRequest{Forward: data.ToJtDTO()})
	if err != nil {
		return "", err
	}
	if r == nil || len(r.ForwardId) == 0 {
		return "", errors.New("未返回转发 ID")
	}

	uid := string(r.ForwardId)
	data.ctx = info.ctx
	data.Target = info
	info.setForward(uid, data)
	logger.Sugar.Infof("已开启转发 %s  %s -> %s, id: %s", data.Info.Proto, data.Info.LAddr, data.Info.RAddr, uid)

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
	logger.Sugar.Infof("RunCustomer stream id: %d", stream.StreamID())

	if f.Info.Proto == "tcp" {
		rc, err := net.Dial("tcp", f.Info.LAddr)
		if err != nil {
			logger.Sugar.Errorf("RunCustomer TCP dial error: %s", err)
			stream.CancelRead(0)
			stream.CancelWrite(0)
			return err
		}
		go f.pipe(stream, rc)

	} else if f.Info.Proto == "udp" {
		addr, err := net.ResolveUDPAddr("udp", f.Info.LAddr)
		if err != nil {
			stream.CancelRead(0)
			stream.CancelWrite(0)
			return err
		}
		conn, err := net.DialUDP("udp", nil, addr)
		if err != nil {
			stream.CancelRead(0)
			stream.CancelWrite(0)
			return err
		}
		go f.runUDPCustomer(stream, conn)
	} else {
		stream.CancelRead(0)
		stream.CancelWrite(0)
		return fmt.Errorf("unsupported forwarding protocol: %s", f.Info.Proto)
	}
	return nil
}

func (f *Forward) RunTCPMaster(info *Info, ln net.Listener) {
	logger.Sugar.Infof("RunMaster TCP listen: %s", f.Info.RAddr)
	stop := context.AfterFunc(f.ctx, func() { _ = ln.Close() })
	defer stop()
	defer ln.Close()

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-f.ctx.Done():
				_ = ln.Close()
				return
			default:
				logger.Sugar.Errorf("Accept error: %s", err)
				continue
			}
		}

		go func() {
			stream, id, err := info.OpenDataStream()
			if err != nil {
				_ = conn.Close()
				return
			}

			req, err := info.grpcClient.ForwardStream(f.ctx, &jetty_grpc.ForwardStreamRequest{StreamID: id, ForwardId: f.UUID})
			if err != nil || req == nil || !req.Success {
				_ = conn.Close()
				_ = stream.Close()
				f.Stop()
				return
			}

			go f.pipe(stream, conn)
		}()
	}
}

func (f *Forward) RunUDPMaster(info *Info, udpLn *net.UDPConn) {
	logger.Sugar.Infof("RunMaster UDP listen: %s", f.Info.RAddr)
	buf := make([]byte, 65535)
	var udpSessions sync.Map
	stop := context.AfterFunc(f.ctx, func() { _ = udpLn.Close() })
	defer stop()
	defer udpLn.Close()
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
				logger.Sugar.Error("UDP Read error:", err)
				continue
			}
		}

		payload := make([]byte, n)
		copy(payload, buf[:n])

		var stream *quic.Stream

		val, ok := udpSessions.Load(clientAddr.String())

		if !ok {
			s, id, err := info.OpenDataStream()
			if err != nil {
				continue
			}
			req, err := info.grpcClient.ForwardStream(f.ctx, &jetty_grpc.ForwardStreamRequest{StreamID: id, ForwardId: f.UUID})
			if err != nil || req == nil || !req.Success {
				s.CancelRead(0)
				s.CancelWrite(0)
				continue
			}

			stream = s
			udpSessions.Store(clientAddr.String(), stream)

			go func(addr *net.UDPAddr, st *quic.Stream) {
				defer udpSessions.Delete(addr.String())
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
	done := make(chan struct{}, 2)

	go func() {
		io.Copy(a, b)
		done <- struct{}{}
	}()
	go func() {
		io.Copy(b, a)
		done <- struct{}{}
	}()

	select {
	case <-done:
	case <-f.ctx.Done():
	}

	var once sync.Once
	once.Do(func() {
		_ = a.Close()
		_ = b.Close()
	})
}

func (f *Forward) Stop() {
	if f.cancel != nil {
		f.cancel()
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
