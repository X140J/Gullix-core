package JettyNat

import (
	"context"
	"fmt"
	"net"
	"sync"

	"core/logger"

	"github.com/quic-go/quic-go"
)

var NatInfoMgr *NatInfoManager

func CreatManager(config *AppConfig) (*NatInfoManager, error) {
	pool, err := NewIPPool(config.Tun.IPPool, config.Tun.Gateway)
	if err != nil {
		logger.Sugar.Error(err)
		return nil, err
	}

	var m = &NatInfoManager{
		Config:        config,
		jetty:         make(map[string]*Info),
		ForwardServer: make(map[string]*ForwardServer),
		TunIPPool:     pool,
	}
	NatInfoMgr = m
	err = m.init()
	if err != nil {
		return nil, err
	}

	return m, nil
}

type NatInfoManager struct {
	QUICTransport *quic.Transport
	Config        *AppConfig
	jetty         map[string]*Info
	ForwardServer map[string]*ForwardServer
	TunIPPool     *IPPool
	CurrentSpeed  CurrentSpeed
	Cancel        context.CancelFunc
	Ctx           context.Context
	mu            sync.Mutex
}

func (m *NatInfoManager) GetByName(name string) (*Info, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, v := range m.jetty {
		if v.Name == name {
			return v, true
		}
	}

	return nil, false
}

func (m *NatInfoManager) DirectConnect(addr net.Addr) error {
	m.mu.Lock()
	info, ok := m.jetty[addr.String()]
	m.mu.Unlock()
	if ok {
		if info.Status == "Online" {
			logger.Sugar.Warn("目标已连接,请勿重复连接", ok, addr)
			return fmt.Errorf("目标已连接,请勿重复连接,Addr:%v \n", addr)
		}
	}

	conn, err := DirectConnect(context.Background(), addr)
	if err != nil {
		logger.Sugar.Warnf("连接失败: %s", err)
		return err
	}

	_, err = m.Register(conn, 1, nil)
	if err != nil {
		logger.Sugar.Error(err)
		return err
	}

	return nil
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
		return nil, err
	}

	return conn, nil
}
