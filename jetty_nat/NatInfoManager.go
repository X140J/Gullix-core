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
	"core/logger"
	"core/version"
	"errors"
	"fmt"
	"net"
	"sort"
	"sync"
	"time"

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
		version:       version.Version(),
		Config:        config,
		jetty:         make(map[string]*Info),
		forwardServer: make(map[string]*ForwardServer),
		tunIPPool:     []*IPPool{},
	}
	previous := GetManager()
	SetManager(m)
	err := m.init()
	if err != nil {
		if m.cancel != nil {
			m.cancel()
		}
		if m.quicTransport != nil {
			_ = m.quicTransport.Close()
		}
		SetManager(previous)
		return nil, err
	}

	return m, nil
}

// NewManager 构造一个尚未启动网络的管理器：只填入版本、配置与上下文。
// 供测试或只读调用方使用；生产路径必须用 CreatManager，它会在校验配置后
// 完成初始化并开始监听 UDP 端口。
func NewManager(ctx context.Context, config *AppConfig) *NatInfoManager {
	return &NatInfoManager{
		version: version.Version(),
		Config:  config,
		ctx:     ctx,
	}
}

type NatInfoManager struct {
	version string

	quicTransport *quic.Transport
	Config        *AppConfig

	jetty map[string]*Info

	forwardServer map[string]*ForwardServer
	tunIPPool     []*IPPool
	OccupiedIP    []*net.IPNet
	CurrentSpeed  CurrentSpeed

	networkMu sync.RWMutex
	network   NetworkDiagnostic

	cancel context.CancelFunc
	ctx    context.Context

	mu    sync.Mutex
	tunMu sync.Mutex

	relayMu       sync.Mutex
	relayIngress  map[string]*relayPath
	relaySessions map[*Forward]relaySession
}

// GetVersion 返回本核心的版本号，等价于 version.Version()。
// 保留实例方法是为了让持有管理器的对象（core_api / jetty_api）无需再导入 version 包。
func (m *NatInfoManager) GetVersion() string {
	if m == nil || m.version == "" {
		return version.Version()
	}
	return m.version
}

// GetVersionInfo 返回本核心的完整构建信息（版本号、提交、构建时间、平台），
// 供 core_api 与 jetty_api 的 GetVersion RPC 直接填充响应。
func (m *NatInfoManager) GetVersionInfo() version.Info {
	return version.Current()
}

// Stop 取消核心上下文并关闭 QUIC 传输层，可重复调用。
func (m *NatInfoManager) Stop() {
	if m.cancel != nil {
		m.cancel()
	}
	if m.quicTransport != nil {
		_ = m.quicTransport.Close()
	}
}

func (m *NatInfoManager) GetInfoByName(name string) (*Info, bool) {
	m.mu.Lock()
	list := make([]*Info, 0, len(m.jetty))
	for _, v := range m.jetty {
		list = append(list, v)
	}
	m.mu.Unlock()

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
		return nil, err
	}

	info, err := m.Register(conn, 1, nil)
	if err != nil {
		logger.Sugar.Errorf("直连注册失败 (目标=%s): %v", addr, err)
		return nil, err
	}

	return info, err
}

func (m *NatInfoManager) JettyConnect(from string, to string) error {
	fromInfo, ok := m.GetInfoByName(from)
	if !ok {
		return fmt.Errorf("未找到接应对象")
	}
	_, ok = m.GetInfoByName(to)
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
	pc := NatInfoMgr.quicTransport

	conn, err := pc.Dial(
		ctx,
		targetAddr,
		NatInfoMgr.Config.TlsConfig,
		NatInfoMgr.Config.QuicConfig,
	)
	if err != nil {
		// "timeout: no recent network activity" 是裸错，用户看不出是握手超时还是空闲超时，
		// 这里按 quic-go 的错误类型翻译成可操作的原因。
		reason := "目标未响应或 UDP 端口不可达"
		var hsErr *quic.HandshakeTimeoutError
		var idleErr *quic.IdleTimeoutError
		switch {
		case errors.As(err, &hsErr):
			reason = "QUIC 握手超时：对端未在超时内完成握手（通常是对端未监听、端口被防火墙拦截或地址不可达）"
		case errors.As(err, &idleErr):
			reason = "连接空闲超时：握手后长时间无网络活动（对端可能掉线）"
		}
		logger.Sugar.Warnf("QUIC 拨号失败 目标=%s：%s（原因: %v）", targetAddr, reason, err)
		return nil, fmt.Errorf("%s: %w", reason, err)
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

func (m *NatInfoManager) GetNetworkDiagnostic() NetworkDiagnostic {
	m.networkMu.RLock()
	defer m.networkMu.RUnlock()
	return m.network
}

func (m *NatInfoManager) setNetworkDiagnostic(result NetworkDiagnostic) {
	m.networkMu.Lock()
	m.network = result
	m.networkMu.Unlock()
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
		if info.GetStatus() == Online {
			JettyInfos = append(JettyInfos, info)
		}
	}

	sort.Slice(JettyInfos, func(i, j int) bool {
		return JettyInfos[i].GetName() < JettyInfos[j].GetName()
	})
	return JettyInfos
}

func (m *NatInfoManager) setInfo(pubkey string, info *Info) {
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
	info, ok := m.GetInfoByName(name)
	if ok {
		err := info.Close()
		if err != nil {
			logger.Sugar.Warnf("CloseErr: %s", err)
		}
	}
}

func (m *NatInfoManager) Register(conn *quic.Conn, mod int, master *Info) (info *Info, err error) {
	return m.register(conn, mod, master, "", nil)
}

func (m *NatInfoManager) register(conn *quic.Conn, mod int, master *Info, expectedKey string, path *relayPath) (info *Info, err error) {
	defer func() {
		if err != nil {
			// 这里记录了拒绝的完整原因：握手/鉴权/审批/超时都在 err 里，日志不再只有一句"已拒绝连接"。
			remote := "未知"
			if conn != nil {
				remote = conn.RemoteAddr().String()
			}
			logger.Sugar.Errorf("已拒绝连接 (远端=%s): %v", remote, err)

			if info != nil {
				info.SetStatus(Offline)
			}

			if conn != nil {
				// 把具体原因回传给对端，避免对端只看到 "Registration Failed"。
				err := conn.CloseWithError(400, "Registration Failed: "+err.Error())
				if err != nil {
					logger.Sugar.Warnf("关闭被拒绝的连接 %s 失败: %v", remote, err)
					return
				}
			}
			return
		}
	}()

	ctx, cancel := context.WithCancel(m.ctx)
	defer func() {
		if err != nil {
			cancel()
		}
	}()
	stopCancel := context.AfterFunc(conn.Context(), cancel)
	context.AfterFunc(ctx, func() { stopCancel() })
	remoteAddr := conn.RemoteAddr()
	remoteID := remoteAddr.String()
	if path == nil && mod == 0 {
		m.relayMu.Lock()
		path = m.relayIngress[relayAddressKey(remoteAddr)]
		m.relayMu.Unlock()
	}

	info = &Info{
		Name:        remoteID,
		Addr:        remoteAddr,
		master:      master,
		Mod:         mod,
		Status:      Handshaking,
		connectTime: time.Now(),
		quic: QuicConnection{
			Conn:       conn,
			DataStream: make(map[uint64]*quic.Stream),
			WaitStream: make(map[uint64]chan *quic.Stream),
		},
		Forwards: make(map[string]*Forward),

		ctx:           ctx,
		cancel:        cancel,
		localApproved: make(chan struct{}),
	}

	ch := make(chan error, 1)
	err = info.startControlStream(ch)
	if err != nil {
		logger.Sugar.Errorf("控制流建立失败 (远端=%s): %v", remoteID, err)
		return info, fmt.Errorf("控制流建立失败 (远端=%s): %w", remoteID, err)
	}

	select {
	case err := <-ch:
		if err != nil {
			info.SetStatus(Offline)
			return info, err
		}
	case <-ctx.Done():
		return info, ctx.Err()
	case <-time.After(15 * time.Second):
		info.SetStatus(Offline)
		err = fmt.Errorf("连接 %s 超时：15 秒内未完成控制流与对端节点信息交换（对端可能拒绝、离线或控制流未就绪）", remoteID)
		return info, err
	}

	if path != nil {
		expectedKey = path.peer
	}
	if expectedKey != "" && expectedKey != info.GetPubKey() {
		return info, errors.New("对端身份与请求公钥不匹配")
	}
	if err := info.verifyRemoteIdentity(m.Config); err != nil {
		return info, err
	}
	close(info.localApproved)
	if err := info.awaitRemoteApproval(m.Config); err != nil {
		return info, err
	}
	if err := ctx.Err(); err != nil {
		return info, err
	}

	if path != nil {
		if err := path.forward.context().Err(); err != nil {
			return info, err
		}
		info.mu.Lock()
		info.isRelay, info.relayPubKey = true, path.via
		info.mu.Unlock()
		stop := context.AfterFunc(path.forward.context(), func() { _ = conn.CloseWithError(0, "relay closed") })
		context.AfterFunc(conn.Context(), func() {
			if stop() {
				path.forward.Stop()
				_ = path.forward.Target.requestStopForward(path.forward.UUID)
			}
		})
	}
	info.SetStatus(Online)

	m.setInfo(info.PublicKey, info)
	info.authorized.Store(true)
	if path != nil && path.ready != nil {
		select {
		case path.ready <- info:
		default:
		}
	}

	logger.Sugar.Infof("已接收连接: %s（远端=%s）", info.Name, info.Addr)
	go info.watchConn(conn)
	SendNewConnectCh(info)

	go func() {
		his := ExtractToHistory(info)
		if err := his.SaveHistoryToTmpJSON(); err != nil {
			logger.Sugar.Errorf("保存连接历史失败: %v", err)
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

func (m *NatInfoManager) AddIPPool(pool *IPPool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tunIPPool = append(m.tunIPPool, pool)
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
