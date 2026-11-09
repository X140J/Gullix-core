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
	"core/jetty_grpc"
	"errors"
	"fmt"
	"net"
	"sort"
	"sync"
	"time"
	"uuid"

	"core/logger"

	"github.com/quic-go/quic-go"
)

var (
	NatInfoMgr *NatInfoManager
	managerMu  sync.RWMutex
)

// SetManager 与 GetManager 统一保护全局管理器的读写，
// 避免信号处理协程与启动流程并发访问 NatInfoMgr 造成数据竞争。
func SetManager(m *NatInfoManager) {
	managerMu.Lock()
	NatInfoMgr = m
	managerMu.Unlock()
}

func GetManager() *NatInfoManager {
	managerMu.RLock()
	defer managerMu.RUnlock()
	return NatInfoMgr
}

func CreatManager(config *AppConfig) (*NatInfoManager, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	var m = &NatInfoManager{
		Config:        config,
		jetty:         make(map[string]*Info),
		ForwardServer: make(map[string]*ForwardServer),
		TunIPPool:     []*IPPool{},
	}
	previous := GetManager()
	SetManager(m)
	err := m.init()
	if err != nil {
		if m.Cancel != nil {
			m.Cancel()
		}
		if m.QUICTransport != nil {
			_ = m.QUICTransport.Close()
		}
		SetManager(previous)
		return nil, err
	}

	return m, nil
}

type NatInfoManager struct {
	QUICTransport *quic.Transport
	Config        *AppConfig

	jetty map[string]*Info

	ForwardServer map[string]*ForwardServer
	TunIPPool     []*IPPool
	OccupiedIP    []*net.IPNet
	CurrentSpeed  CurrentSpeed

	Cancel context.CancelFunc
	Ctx    context.Context

	mu    sync.Mutex
	tunMu sync.Mutex
}

func (m *NatInfoManager) GetByName(name string) (*Info, bool) {
	m.mu.Lock()
	list := make([]*Info, 0, len(m.jetty))
	for _, v := range m.jetty {
		list = append(list, v)
	}
	m.mu.Unlock()

	// 在锁外通过 GetName 读取（Name 由 info.mu 保护），避免 m.mu 与 info.mu 嵌套
	for _, v := range list {
		if v.GetName() == name {
			return v, true
		}
	}

	return nil, false
}

func (m *NatInfoManager) DirectConnect(addr net.Addr) (*Info, error) {
	conn, err := DirectConnect(context.Background(), addr)
	if err != nil {
		logger.Sugar.Warnf("连接 %s 失败: %s", addr.String(), err)
		return nil, err
	}

	info, err := m.Register(conn, 1, nil)
	if err != nil {
		logger.Sugar.Error(err)
		return nil, err
	}

	return info, err
}

func (m *NatInfoManager) JettyConnect(from string, to string) error {
	fromInfo, ok := m.GetByName(from)
	if !ok {
		return fmt.Errorf("未找到接应对象")
	}
	_, ok = m.GetByName(to)
	if ok {
		return fmt.Errorf("已连接同名对象")
	}
	if to == m.Config.Common.Name {
		return fmt.Errorf("不能为自己")
	}

	conn, err := JettyConnect(context.Background(), fromInfo, to)
	if err != nil {
		return err
	}

	_, err = m.Register(conn, 2, fromInfo)
	if err != nil {
		return err
	}

	return nil
}

func (m *NatInfoManager) GetAllConnectionsAddr() []string {
	var Addrs []string
	m.mu.Lock()
	for a, _ := range m.jetty {
		Addrs = append(Addrs, a)
	}
	m.mu.Unlock()
	return Addrs
}

func (m *NatInfoManager) CloseAllForwards() {
	list := m.GetAllOnForWardServers()
	for k := range list {
		list[k].Stop()
	}
}

func DirectConnect(ctx context.Context, targetAddr net.Addr) (*quic.Conn, error) {
	pc := NatInfoMgr.QUICTransport

	conn, err := pc.Dial(
		ctx,
		targetAddr,
		NatInfoMgr.Config.TlsConfig,
		NatInfoMgr.Config.QuicConfig,
	)
	if err != nil {
		logger.Sugar.Warnf("连接 %s 失败: %s", targetAddr, err)
		return nil, err
	}

	return conn, nil
}

func (m *NatInfoManager) GetAllConnections() []*Info {
	var JettyInfos []*Info

	m.mu.Lock()
	for _, info := range m.jetty {
		JettyInfos = append(JettyInfos, info)
	}
	m.mu.Unlock()

	return JettyInfos
}

func (m *NatInfoManager) GetAllConnectionsOrderByName() []*Info {

	m.mu.Lock()
	JettyInfos := make([]*Info, 0, len(m.jetty))
	for _, info := range m.jetty {
		JettyInfos = append(JettyInfos, info)
	}
	m.mu.Unlock()

	sort.Slice(JettyInfos, func(i, j int) bool {
		return JettyInfos[i].GetName() < JettyInfos[j].GetName()
	})

	return JettyInfos
}

func (m *NatInfoManager) GetAllOnlineConnectionsOrderByName() []*Info {
	m.mu.Lock()
	all := make([]*Info, 0, len(m.jetty))
	for _, info := range m.jetty {
		all = append(all, info)
	}
	m.mu.Unlock()

	// Status 由 info.mu 保护，不能持 m.mu 读取，否则与心跳协程竞争
	JettyInfos := make([]*Info, 0, len(all))
	for _, info := range all {
		if info.GetStatus() == "Online" {
			JettyInfos = append(JettyInfos, info)
		}
	}

	sort.Slice(JettyInfos, func(i, j int) bool {
		return JettyInfos[i].GetName() < JettyInfos[j].GetName()
	})
	return JettyInfos
}

func (m *NatInfoManager) SetInfo(pubkey string, info *Info) {
	m.mu.Lock()
	old, ok := m.jetty[pubkey]
	m.jetty[pubkey] = info
	m.mu.Unlock()

	if ok {
		_ = old.Close()
	}
}

func (m *NatInfoManager) CloseAllConnection() {
	infos := m.GetAllConnections()
	for _, v := range infos {
		err := v.Close()
		if err != nil {
			logger.Sugar.Warnf("CloseErr: %s", err)
		}
	}
	return
}

func (m *NatInfoManager) CloseByName(name string) {
	info, ok := m.GetByName(name)
	if ok {
		err := info.Close()
		if err != nil {
			logger.Sugar.Warnf("CloseErr: %s", err)
		}
	}
}

func (m *NatInfoManager) Register(conn *quic.Conn, mod int, master *Info) (info *Info, err error) {
	defer func() {
		if err != nil {
			logger.Sugar.Error("已拒绝连接: ", err)

			if info != nil {
				info.mu.Lock()
				info.Status = "Offline"
				info.mu.Unlock()
			}

			if conn != nil {
				err := conn.CloseWithError(400, err.Error())
				if err != nil {
					logger.Sugar.Warnf("CloseErr: %s", err)
					return
				}
			}
			return
		}
	}()

	ctx, cancel := context.WithCancel(m.Ctx)
	remoteAddr := conn.RemoteAddr()
	remoteID := remoteAddr.String()

	info = &Info{
		Name:        remoteID,
		Addr:        remoteAddr,
		master:      master,
		Mod:         mod,
		Status:      "Handshaking",
		connectTime: time.Now(),
		quic: QuicConnection{
			Conn:       conn,
			DataStream: make(map[uint64]*quic.Stream),
			WaitStream: make(map[uint64]chan *quic.Stream),
		},
		Forwards: make(map[string]*Forward),

		ctx:    ctx,
		cancel: cancel,
	}

	ch := make(chan error, 1)
	err = info.startControlStream(ch)
	if err != nil {
		logger.Sugar.Error("StartControlStream failed:", err)
		return info, err
	}

	select {
	case err := <-ch:
		if err != nil {
			m.mu.Lock()
			info.Status = "Offline"
			m.mu.Unlock()
			return info, err
		}
	case <-time.After(15 * time.Second):
		m.mu.Lock()
		info.Status = "Offline"
		m.mu.Unlock()
		err = fmt.Errorf("StartControlStream failed: %s", "Timeout")
		return info, err
	}

	err = info.checkInfo()
	if err != nil {
		return info, err
	}

	info.SetStatus("Online")

	m.SetInfo(info.PublicKey, info)

	logger.Sugar.Infof("Connect 已接收连接: %s", info.Name)
	go info.watchConn(conn)
	SendNewConnectCh(info)

	go func() {
		his := ExtractToHistory(info)
		if err := his.SaveHistoryToTmpJSON(); err != nil {
			logger.Sugar.Error(err)
		}
	}()

	go func() {
		if m.Config.Tun.On {
			resp, err := info.grpcClient.DoTunMode(info.ctx, &jetty_grpc.BaseRespown{Success: m.Config.Tun.On})
			if err != nil {
				return
			}
			if resp == nil {
				return
			}

			if resp.Success {
				err := info.StartTunMode()
				if err != nil {
					logger.Sugar.Warnf("自动开启组网失败 %s", err)
					return
				}
			}
		}
	}()

	return info, nil
}

func (m *NatInfoManager) GetInfoByPubKey(pubKey string) (*Info, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	info, ok := m.jetty[pubKey]
	return info, ok
}

func (m *NatInfoManager) ToPubKeyConnect(pubKey string) error {
	info, ok := m.GetInfoByPubKey(pubKey)
	if ok && info != nil && !info.IsRelay() {
		if info.GetStatus() == "Online" {
			logger.Sugar.Infof("目标已经连接: %s", info.Name)
			return errors.New(fmt.Sprintf("目标已经连接: %s", info.Name))
		}
		err := info.Reconnect()
		return err
	}
	UUID, _ := uuid.New().MarshalText()
	infos := m.GetAllConnections()
	ctx, cancel := context.WithCancel(m.Ctx)
	pMsg := &jetty_grpc.JettyPubConnectRequest{
		UUID:       UUID,
		FormPubkey: m.Config.Key.PublicKey,
		ToPubKey:   pubKey,
		Addr:       "",
		Time:       time.Now().String(),
	}

	var Addr chan string
	Addr = make(chan string, 1)
	go func() {
		var wg sync.WaitGroup
		for _, v := range infos {
			if v == nil || v.IsRelay() {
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
		cancel()
	}()

	select {
	case addr := <-Addr:
		cancel()
		ad, err := net.ResolveUDPAddr("udp", addr)
		if err != nil {
			return err
		}
		_, err = m.DirectConnect(ad)
		if err != nil {
			return err
		}
		return nil
	case <-ctx.Done():
		return errors.New("未找到目标")
	case <-time.After(pubKProbe.probeTTL):
		cancel()
		return errors.New(fmt.Sprintf("已停止"))
	}
}

func (m *NatInfoManager) AddIPPool(pool *IPPool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.TunIPPool = append(m.TunIPPool, pool)
}

func (m *NatInfoManager) AddOccupiedIP(ctx context.Context, ipNet *net.IPNet) {
	m.mu.Lock()
	m.OccupiedIP = append(m.OccupiedIP, ipNet)
	m.mu.Unlock()

	go func() {
		<-ctx.Done()
		m.RemoveOccupiedIP(ipNet)
	}()
}

func (m *NatInfoManager) RemoveOccupiedIP(ipNet *net.IPNet) bool {
	if ipNet == nil {
		return false
	}

	target := ipNet.String()

	m.mu.Lock()
	defer m.mu.Unlock()

	for i, current := range m.OccupiedIP {
		if current == nil || current.String() != target {
			continue
		}

		copy(m.OccupiedIP[i:], m.OccupiedIP[i+1:])
		m.OccupiedIP[len(m.OccupiedIP)-1] = nil
		m.OccupiedIP = m.OccupiedIP[:len(m.OccupiedIP)-1]
		return true
	}

	return false
}

func (m *NatInfoManager) GetOccupiedIP() []*net.IPNet {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.OccupiedIP
}
