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
	"errors"
	"fmt"
	"net"
	"sync"
	"time"
	"uuid"

	"core/jetty_grpc"
	"core/logger"

	"github.com/quic-go/quic-go"
)

type JettConnectMethod struct {
	TargetID  string    `json:"targetID"`
	TagetAddr string    `json:"tagetAddr"`
	Time      time.Time `json:"time"`
}

func (i *JettConnectMethod) ToAddr() (net.Addr, error) {
	addr, err := net.ResolveUDPAddr("udp", i.TagetAddr)
	if err != nil {
		return nil, err
	}

	return addr, nil
}

// JettyConnect Jetty对穿连接,返回连接quic的conn
func JettyConnect(ctx context.Context, jt *Info, targetID string) (*quic.Conn, error) {
	req, err := jt.grpcClient.ToJettyConnect(context.Background(), &jetty_grpc.ToJettyConnectRequest{TargetName: targetID})
	if err != nil {
		return nil, err
	}
	addr, err := net.ResolveUDPAddr("udp", req.Addr)
	if err != nil {
		return nil, err
	}
	go sendPackage(addr)

	WaitNextSecond()
	conn, err := DirectConnect(ctx, addr)
	if err != nil {
		return nil, err
	}
	logger.Sugar.Infoln("Jetty connected:", conn.RemoteAddr())

	return conn, nil
}

func (info *Info) JettyConnect(to string) error {
	// 注意：这里必须用独立变量名，不能遮蔽接收者 info，
	// 否则下面传给 JettyConnect 的将是目标节点而不是本节点
	if target, ok := NatInfoMgr.GetByName(to); ok {
		if target.GetStatus() == "Online" {
			return fmt.Errorf("已连接同名对象")
		}
	}

	conn, err := JettyConnect(context.Background(), info, to)
	if err != nil {
		return err
	}

	logger.Sugar.Infoln("jetty connect addr :", conn.RemoteAddr())

	_, err = NatInfoMgr.Register(conn, 2, info)
	if err != nil {
		return err
	}

	return nil
}

func (info *Info) GetConnectionsList() []string {
	list, err := info.grpcClient.GetConnections(context.Background(), nil)
	if err != nil {
		return nil
	}

	return list.List
}

func sendPackage(addr net.Addr) {

	WaitNextSecond()

	logger.Sugar.Infoln("start send package", addr)
	i := 0
	for i < 5 {
		i++
		WaitNextSecond()
		_, err := NatInfoMgr.QUICTransport.Conn.WriteTo([]byte("hello"), addr)
		if err != nil {
			logger.Sugar.Error(err)
		}
	}
}

// WaitNextSecond 等待到下一整数秒
func WaitNextSecond() {
	now := time.Now()
	next := now.Truncate(time.Second).Add(time.Second)
	time.Sleep(time.Until(next))
}

func (m *NatInfoManager) RelayConnect(toPubkey string, relayPubkey string) error {
	logger.Sugar.Infof("开始中继连接: 中继 %s 连接对象: %s -> %s", relayPubkey, m.Config.Key.PublicKey, toPubkey)
	relayInfo, ok := m.GetInfoByPubKey(relayPubkey)
	if !ok {
		err := m.ToPubKeyConnect(relayPubkey)
		if err != nil {
			return errors.New(fmt.Sprintf("无法连接到中继: %s", err))
		}
		relayInfo, ok = m.GetInfoByPubKey(relayPubkey)
		if !ok {
			return errors.New("查找中继出错")
		}
	}
	uid, err := relayInfo.StartForward(&Forward{
		Name: fmt.Sprintf("relay-%s", toPubkey),
		Info: ForwardInfo{
			LAddr: fmt.Sprintf("127.0.0.1:%s", m.Config.Common.ListenPort),
			RAddr: "127.0.0.1:0",
			Proto: "udp",
		},
	})
	if err != nil {
		return errors.New(fmt.Sprintf("开启中继转发失败: %s", err))
	}

	_, err = relayInfo.grpcClient.ToRelayRequest(m.Ctx, &jetty_grpc.RelayRequest{
		ForwardId:  uid,
		ToPubKey:   toPubkey,
		FromPubKey: m.Config.Key.PublicKey,
	})
	if err == nil {
		if target, ok := m.GetInfoByPubKey(toPubkey); ok && target != nil {
			target.SetRelay(true)
		}
	}

	return err
}

func (m *NatInfoManager) ToPubKeyConnect(pubKey string) error {
	return m.toPubKeyConnect(m.Ctx, pubKey)
}

func (m *NatInfoManager) toPubKeyConnect(requestCtx context.Context, pubKey string) error {
	if err := requestCtx.Err(); err != nil {
		return err
	}
	info, ok := m.GetInfoByPubKey(pubKey)
	if ok && info != nil && !info.IsRelay() {
		if info.GetStatus() == "Online" {
			logger.Sugar.Infof("目标已经连接: %s", info.Name)
			return errors.New(fmt.Sprintf("目标已经连接: %s", info.Name))
		}
		if info.Addr != nil {
			_, err := m.connectRelayIncoming(requestCtx, info.Addr)
			return err
		}
	}
	UUID, _ := uuid.New().MarshalText()
	infos := m.GetAllConnections()
	ctx, cancel := context.WithTimeout(requestCtx, pubKProbe.probeTTL)
	defer cancel()
	pMsg := &jetty_grpc.JettyPubConnectRequest{
		UUID:       UUID,
		FormPubkey: m.Config.Key.PublicKey,
		ToPubKey:   pubKey,
		Addr:       "",
		Time:       time.Now().String(),
	}

	var Addr chan string
	Addr = make(chan string, 1)
	finished := make(chan struct{})
	go func() {
		var wg sync.WaitGroup
		for _, v := range infos {
			if v == nil || v.IsRelay() || v.grpcClient == nil {
				continue
			}
			wg.Go(func() {
				r, err := v.grpcClient.JettyPubConnect(ctx, pMsg)
				if err != nil {
					return
				}
				if r != nil && r.Addr != "" {
					select {
					case Addr <- r.Addr:
					case <-ctx.Done():
					}
				}
			})
		}
		wg.Wait()
		close(finished)
	}()
	defer func() { cancel(); <-finished }()

	select {
	case addr := <-Addr:
		cancel()
		ad, err := net.ResolveUDPAddr("udp", addr)
		if err != nil {
			return err
		}
		_, err = m.connectRelayIncoming(requestCtx, ad)
		if err != nil {
			return err
		}
		return nil
	case <-ctx.Done():
		if requestCtx.Err() != nil {
			return requestCtx.Err()
		}
		return errors.New("未找到目标")
	case <-finished:
		// 最后一个成功结果与完成信号可能同时就绪。
		select {
		case addr := <-Addr:
			ad, err := net.ResolveUDPAddr("udp", addr)
			if err != nil {
				return err
			}
			_, err = m.connectRelayIncoming(requestCtx, ad)
			return err
		default:
			return errors.New("未找到目标")
		}
	}
}
