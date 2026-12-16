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
	"core/tun"
	"core/tun/tunnel"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"
)

type ConnStatus int

const (
	Offline ConnStatus = iota
	Online
	Handshaking
	Unknown
)

func (c ConnStatus) String() string {
	switch c {
	case Online:
		return "Online"
	case Offline:
		return "Offline"
	case Handshaking:
		return "Handshaking"
	case Unknown:
		return "Unknown"
	default:
		return fmt.Sprintf("ConnStatus(%d)", int(c))
	}
}

type Info struct {
	Status    ConnStatus
	Mod       int
	Name      string
	PublicKey string

	isRelay     bool
	relayPubKey string

	master *Info

	quic QuicConnection
	Addr net.Addr

	tun        *Tun
	grpcClient jetty_grpc.ControlServiceClient

	connectTime time.Time
	Delay       time.Duration
	activeTime  time.Duration
	lastPunch   time.Time

	Forwards        map[string]*Forward
	forwardSetupMu  sync.Mutex
	forwardWorkers  sync.WaitGroup
	stoppedForwards map[string]time.Time

	ctx    context.Context
	cancel context.CancelFunc

	localApproved chan struct{}
	authorized    atomic.Bool
	authMu        sync.Mutex
	peerInfoSent  bool
	authChallenge []byte
	authSignature string

	mu          sync.Mutex
	reconnectMu sync.Mutex
}

type ForwardInfo struct {
	LAddr string `json:"LAddr"`
	RAddr string `json:"RAddr"`
	Proto string `json:"Proto"`
}

type QuicConnection struct {
	Conn          *quic.Conn
	ControlStream *quic.Stream
	DataStream    map[uint64]*quic.Stream
	WaitStream    map[uint64]chan *quic.Stream
	DataStreamID  atomic.Uint64
	Cancel        context.CancelCauseFunc
}

type Tun struct {
	tunAddr string
	dev     *tun.Device
	stream  *quic.Stream
	ctx     context.Context
	cancel  context.CancelFunc
}

// ToDTO 将底层的 Info 实体安全地转换为可传输的 DTO 对象
func (info *Info) ToDTO() *core_grpc.InfoDTO {
	info.mu.Lock()
	defer info.mu.Unlock()

	// 1. 安全提取 Master 名称
	masterName := "None"
	if info.master != nil {
		masterName = info.master.Name
	}

	// 2. 安全提取并转换地址
	addrStr := "Unknown"
	if info.Addr != nil {
		addrStr = info.Addr.String()
	}

	tunAddrStr := ""
	if info.tun != nil {
		tunAddrStr = info.tun.tunAddr
	}

	// 3. 返回纯净的结构体
	return &core_grpc.InfoDTO{
		Name:        info.Name,
		PubKey:      info.PublicKey,
		Status:      info.Status.String(),
		MasterName:  masterName,
		Addr:        addrStr,
		TunAddr:     tunAddrStr,
		Delay:       info.Delay.String(),
		ConnectTime: info.connectTime.Format("2006-01-02 15:04:05"),
		ActiveTime:  info.activeTime.String(),
		ForwardNum:  int32(len(info.Forwards)),
	}
}

// ForwardDTO 是专门用于跨端传输的转发规则结构体
type ForwardDTO struct {
	Name       string `json:"name"`
	Notice     string `json:"notice"`
	Master     bool   `json:"master"`
	TargetName string `json:"targetName"`
	LAddr      string `json:"lAddr"` // 本地监听地址
	RAddr      string `json:"rAddr"` // 远程目标地址
	Proto      string `json:"proto"` // 协议类型 (tcp/udp)
}

// IsRelay reports whether this peer connection is carried through a relay.
func (info *Info) IsRelay() bool {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.isRelay
}

func (info *Info) SetRelay(relay bool) {
	info.mu.Lock()
	defer info.mu.Unlock()
	info.isRelay = relay
	if !relay {
		info.relayPubKey = ""
	}
}

func (info *Info) GetName() string {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.Name
}

func (info *Info) SetDelay(t time.Duration) {
	info.mu.Lock()
	defer info.mu.Unlock()
	info.Delay = t
}

func (info *Info) acceptInfo(ch chan error) (err error) {
	defer func() {
		ch <- err
		close(ch)
	}()

	ctx, cancel := context.WithTimeout(info.ctx, peerHandshakeTimeout)
	defer cancel()
	req, err := info.grpcClient.GetPeerInfo(ctx, &jetty_grpc.Null{})
	if err != nil {
		return err
	}
	if !req.GetSuccess() {
		return errors.New("对方未提供握手身份")
	}
	info.mu.Lock()
	info.Name = req.Name
	info.PublicKey = req.PublicKey
	info.mu.Unlock()
	M, ok := NatInfoMgr.GetInfoByName(req.MasterName)
	if ok {
		info.mu.Lock()
		info.master = M
		info.mu.Unlock()
	}

	return nil
}

func (info *Info) allowPunch(now time.Time) bool {
	info.mu.Lock()
	defer info.mu.Unlock()
	if now.Sub(info.lastPunch) < 5*time.Second {
		return false
	}
	info.lastPunch = now
	return true
}

func (info *Info) GetConnectActiveTime() time.Duration {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.activeTime
}

func (info *Info) Remove() error {
	_ = info.Close()

	m := GetManager()
	if m == nil {
		return errors.New("get jettyMgr filed")
	}

	m.mu.Lock()
	delete(m.jetty, info.PublicKey)
	m.mu.Unlock()
	return nil
}

func (info *Info) Close() error {
	info.mu.Lock()
	activeTun := info.tun
	info.mu.Unlock()
	if activeTun != nil {
		activeTun.Close()
	}

	err := info.quic.Conn.CloseWithError(0, "close")
	if err != nil {
		logger.Sugar.Error(err)
		return err
	}
	return nil
}

func (info *Info) watchConn(conn *quic.Conn) {
	ctx := conn.Context()

	// 启动后台心跳协程
	go func() {

		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				info.SetStatus(Offline)
				return
			case <-ticker.C:
				reqc := make(chan time.Duration, 1)
				errc := make(chan error, 1)
				go func() {
					duration, err := info.MeasureLatency(info.ctx, 10*time.Second)
					if err != nil {
						return
					}
					reqc <- duration
				}()

				select {
				case <-reqc:
					info.SetStatus(Online)
					info.SetDelay(info.GetConnectionStats().SmoothedRTT)
					info.SetActiveTimeSinceConnect()
				case <-errc:
					info.SetStatus(Offline)
					return
				case <-time.After(2 * time.Second):
					info.SetStatus(Unknown)
				case <-ctx.Done():
					info.SetStatus(Offline)
					return
				}
			}
		}
	}()

	<-conn.Context().Done()
	if info.cancel != nil {
		info.cancel()
	}

	SendNewDisconnectCh(info)

	info.mu.Lock()
	forwardsToStop := info.Forwards
	info.Forwards = make(map[string]*Forward)
	info.mu.Unlock()

	for _, f := range forwardsToStop {
		f.Stop()
	}

	logger.Sugar.Infof("与 %s 断开连接", info.Name)
}

func (info *Info) GetConnectionStats() quic.ConnectionStats {
	info.mu.Lock()
	defer info.mu.Unlock()
	status := info.quic.Conn.ConnectionStats()
	return status
}

// GetTotalTraffic 获取总共的传输字节数，上传|接收|丢包率
func (info *Info) GetTotalTraffic() (uint64, uint64, float64) {
	status := info.GetConnectionStats()

	var lossRate float64
	totalSent := status.PacketsSent + status.PacketsLost
	if totalSent > 0 {
		lossRate = float64(status.PacketsLost) / float64(totalSent)
	}

	return status.BytesSent, status.BytesReceived, lossRate
}

func (info *Info) SetStatus(s ConnStatus) {
	info.mu.Lock()
	defer info.mu.Unlock()
	info.Status = s
}

func (info *Info) SetName(name string) {
	info.mu.Lock()
	info.Name = name
	info.mu.Unlock()
}

func (info *Info) GetStatus() ConnStatus {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.Status
}

func (info *Info) GetPubKey() string {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.PublicKey
}

func (info *Info) GetForwardByID(id string) (*Forward, bool) {
	info.mu.Lock()
	defer info.mu.Unlock()
	f, ok := info.Forwards[id]
	return f, ok
}

func (info *Info) setForward(id string, f *Forward) {
	f.UUID = id

	info.mu.Lock()
	defer info.mu.Unlock()
	info.Forwards[id] = f
}

func (info *Info) StopForwardByID(id string) error {
	f, ok := info.GetForwardByID(id)
	if !ok {
		return errors.New("未找到目标转发")
	}
	f.Stop()
	return info.requestStopForward(id)
}

func (info *Info) removeForwardByID(id string) {
	info.mu.Lock()
	defer info.mu.Unlock()

	delete(info.Forwards, id)
}

// snapshotForwards 并发安全地复制当前所有转发任务，供遍历/排序使用
func (info *Info) snapshotForwards() []*Forward {
	info.mu.Lock()
	defer info.mu.Unlock()
	out := make([]*Forward, 0, len(info.Forwards))
	for _, f := range info.Forwards {
		out = append(out, f)
	}
	return out
}

// GetMaster 并发安全地读取上级节点
func (info *Info) GetMaster() *Info {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.master
}

// SetMaster 并发安全地设置上级节点
func (info *Info) SetMaster(m *Info) {
	info.mu.Lock()
	info.master = m
	info.mu.Unlock()
}

// SetActiveTimeSinceConnect 记录本次连接已保持的时长（内部加锁读取 connectTime）
func (info *Info) SetActiveTimeSinceConnect() {
	info.mu.Lock()
	info.activeTime = time.Since(info.connectTime)
	info.mu.Unlock()
}

func (info *Info) Reconnect() error {
	info.reconnectMu.Lock()
	defer info.reconnectMu.Unlock()

	currentStatus := info.GetStatus()

	if currentStatus == Online {
		return nil
	}

	if info.master != nil {
		masterStatus := info.master.GetStatus()

		if masterStatus == Offline {
			err := info.master.Reconnect()
			if err != nil {
				return err
			}
		}

		err := info.master.JettyConnect(info.Name)
		if err != nil {
			return err
		}
	} else {
		_, err := NatInfoMgr.DirectConnect(info.Addr)
		if err != nil {
			return err
		}
	}
	return nil
}

func (info *Info) tunActive() bool {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.tun != nil && info.tun.ctx.Err() == nil
}

func (info *Info) tunHostName() string {
	// Node display names are remote input and are never part of hosts file syntax.
	key := info.GetPubKey()
	return "gx-" + key[:min(len(key), 32)] + ".gullix"
}

// StartTunMode 和用户开启一个网段的组网
func (info *Info) StartTunMode() error {
	m := GetManager()
	if !info.peerAuthorized() || m == nil || m.Config == nil || !m.Config.allowsTunJoin(info.GetPubKey()) {
		return errors.New("对端未获准使用 TUN 组网")
	}
	setupCtx, stopSetup := context.WithTimeout(info.ctx, 15*time.Second)
	defer stopSetup()
	resp, err := info.grpcClient.DoTunMode(setupCtx, &jetty_grpc.BaseRespown{Success: true})
	if err != nil {
		return err
	}
	if !resp.GetSuccess() {
		return errors.New("对端未开启 TUN 或未允许本节点组网")
	}

	if info.tunActive() {
		return nil
	}
	peerName := info.tunHostName()
	stream, id, err := info.openDataStream(setupCtx)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(info.ctx)
	context.AfterFunc(ctx, func() { abortDataStream(stream) })
	committed := false
	defer func() {
		if !committed {
			cancel()
		}
	}()
	ipResp, err := info.grpcClient.StartTunMode(setupCtx, &jetty_grpc.DateStreamRespown{Id: id})
	if err != nil {
		return err
	}
	clientIP, hostIP := ipResp.GetVirtualIP(), ipResp.GetGateway()
	ipNet, err := validateTunNetwork(ipResp.GetCIDR(), clientIP, hostIP)
	if err != nil {
		return err
	}
	m.tunMu.Lock()
	defer m.tunMu.Unlock()
	if !m.Config.allowsTunJoin(info.GetPubKey()) {
		return errors.New("对端未获准使用 TUN 组网")
	}
	if info.tunActive() {
		return nil
	}
	localNetworks, err := getLocalIPv4Networks()
	if err != nil {
		return err
	}
	if overlapsAnyNetwork(ipNet, localNetworks) || overlapsAnyNetwork(ipNet, m.GetOccupiedIP()) {
		return fmt.Errorf("对端分配的 TUN 网段 %s 与本地网段重叠", ipNet)
	}
	if err := setupCtx.Err(); err != nil {
		return err
	}

	dev, err := tun.OpenTun(ctx, peerName, clientIP, ipNet.String())
	if err != nil {
		return fmt.Errorf("创建 TUN 失败: %w", err)
	}
	_ = tun.RemoveHost(peerName)
	if err := tun.AddHost(hostIP, peerName); err != nil {
		return err
	}
	logger.Sugar.Infof("已添加解析 %s -> %s", peerName, hostIP)
	SendNewCoreMsgCh(CoreMsg{Level: 0, Msg: fmt.Sprintf("已添加解析 %s -> %s", peerName, hostIP)})

	m.AddOccupiedIP(ctx, ipNet)
	info.SetTun(Tun{tunAddr: clientIP, dev: &dev, stream: stream, ctx: ctx, cancel: cancel})
	committed = true
	go func() {
		defer cancel()
		if err := tunnel.Pipe(ctx, dev, stream); err != nil {
			logger.Sugar.Warnf("tunnel copy err: %s", err)
		}
	}()
	go func() {
		<-ctx.Done()
		_ = tun.RemoveHost(peerName)
		SendNewCoreMsgCh(CoreMsg{Level: 1, Msg: fmt.Sprintf("已与 %s 断开组网", peerName)})
	}()
	return nil
}

func (info *Info) SetTun(tun2 Tun) {
	info.mu.Lock()
	defer info.mu.Unlock()
	info.tun = &tun2
}

func (info *Info) GetForward(name string) (*Forward, bool) {
	info.mu.Lock()
	defer info.mu.Unlock()
	for _, v := range info.Forwards {
		if v.Name == name {
			return v, true
		}
	}

	return nil, false
}

func (t *Tun) Close() {
	t.cancel()
}
