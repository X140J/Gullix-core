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
	"encoding/json"
	"errors"
	"fmt"

	"net"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
)

type Info struct {
	Status    string
	Mod       int
	Name      string
	PublicKey string

	master *Info

	quic QuicConnection
	Addr net.Addr

	tun         *Tun
	grpcClient  jetty_grpc.ControlServiceClient
	connectTime time.Time
	activeTime  time.Duration
	Forwards    map[string]*Forward

	ctx    context.Context
	cancel context.CancelFunc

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
	DataStreamID  uint64
	Cancel        context.CancelCauseFunc
}

type Tun struct {
	tunAddr string
	dev     *tun.Device
	stream  *quic.Stream
	ctx     context.Context
	cancel  context.CancelFunc
}

const (
	JettyConnectType        = "JettyConnect"
	JettyConnectRequestType = "JettyConnectRequest"
	ForwardName             = "ForwardName"
)

// InfoDTO 是专门用于 JSON 传输和 UI 绑定的“脱水版”结构体
// 它只包含基础数据类型 (string, int 等)，极其安全
type InfoDTO struct {
	Name        string `json:"name"`
	Status      string `json:"status"`
	MasterName  string `json:"masterName"`  // 剥离指针，只传名称，防止死循环
	Addr        string `json:"addr"`        // 接口转字符串
	TunAddr     string `json:"tunAddr"`     // IP 转字符串
	ConnectTime string `json:"connectTime"` // 格式化为人类可读的时间
	ActiveTime  string `json:"activeTime"`  // 转换为字符串 (如 "2h15m")
	ForwardNum  int    `json:"forwardNum"`  // 不传整个 map，只传有几个转发任务，防止数据过于臃肿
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
		Status:      info.Status,
		MasterName:  masterName,
		Addr:        addrStr,
		TunAddr:     tunAddrStr,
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

// ToDTO 将包含底层网络监听器的 Forward 实体转换为安全的传输对象
func (f *Forward) ToDTO() *core_grpc.ForwardDTO {
	// 防御性提取绑定的节点名称
	targetName := "Unknown"
	if f.Target != nil {
		targetName = f.Target.Name
	}

	return &core_grpc.ForwardDTO{
		Name:       f.Name,
		Master:     f.Master,
		TargetName: targetName,
		LAddr:      f.Info.LAddr,
		RAddr:      f.Info.RAddr,
		Proto:      f.Info.Proto,
	}
}

func (info *Info) GetName() string {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.Name
}

func (info *Info) checkInfo() (err error) {
	err = info.verifyRemoteIdentity()
	if err != nil {
		logger.Sugar.Error(err)
		return err
	}

	return nil
}

func (info *Info) acceptInfo(ch chan error) (err error) {
	defer func() {
		ch <- err
		close(ch)
	}()

	req, err := info.grpcClient.GetPeerInfo(context.Background(), nil)
	if err != nil {
		return err
	} else if req.Success {
		info.mu.Lock()
		info.Name = req.Name
		info.PublicKey = req.PublicKey
		info.mu.Unlock()
	}
	M, ok := NatInfoMgr.GetByName(req.MasterName)
	if ok {
		info.mu.Lock()
		info.master = M
		info.mu.Unlock()
	}

	return nil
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
	if info.tun != nil {
		info.tun.Close()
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
				info.SetStatus("Offline")
				return
			case <-ticker.C:
				reqc := make(chan bool, 1)
				errc := make(chan error, 1)
				go func() {
					req, err := info.grpcClient.Test(context.Background(), nil)
					if err != nil {
						errc <- err
						return
					}
					reqc <- req.Success
				}()

				select {
				case <-reqc:
					info.SetStatus("Online")
					info.SetActiveTimeSinceConnect()
				case <-errc:
					info.SetStatus("Offline")
					return
				case <-time.After(2 * time.Second):
					info.SetStatus("Unknown")
				case <-ctx.Done():
					info.SetStatus("Offline")
					return
				}
			}
		}
	}()

	<-conn.Context().Done()

	SendNewDisconnectCh(info)

	info.mu.Lock()
	forwardsToStop := info.Forwards
	info.Forwards = make(map[string]*Forward)
	info.mu.Unlock()

	go func() {
		for _, f := range forwardsToStop {
			f.Stop()
		}
	}()

	logger.Sugar.Infof("与 %s 断开连接", info.Name)
}

func (info *Info) SetStatus(s string) {
	info.mu.Lock()
	defer info.mu.Unlock()
	info.Status = s
}

func (info *Info) SetName(name string) {
	info.mu.Lock()
	info.Name = name
	info.mu.Unlock()
}

func (info *Info) GetStatus() string {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.Status
}

func (info *Info) GetPubKey() string {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.PublicKey
}

func (info *Info) GetForward(name string) (*Forward, bool) {
	info.mu.Lock()
	defer info.mu.Unlock()
	f, ok := info.Forwards[name]
	return f, ok
}

func (info *Info) HasForward(name string) bool {
	_, ok := info.GetForward(name)
	return ok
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

func (info *Info) OpenForward(forward *Forward) error {

	msg := Msg{
		ChID:    0,
		Type:    ForwardTYPE,
		Success: true,
		Message: "forward request",
		Data:    nil,
	}

	forward.Master = true
	payload, _ := json.Marshal(forward)
	msg.Data = payload

	err := info.ControlStreamSendMsg(msg)
	if err != nil {
		return err
	}

	forward.Master = false
	err = info.StartForward(forward)
	if err != nil {
		logger.Sugar.Error(err)
		return err
	}

	return nil
}

func (info *Info) SendOpenForwardName(name string, RAddr string) (bool, error) {
	if !IsValidIPPort(RAddr) {
		return false, fmt.Errorf("地址不合法:%s", RAddr)
	}
	_, ok := info.GetForward(name)
	if ok {
		return false, fmt.Errorf("已有正在转发的同名，同对象服务:%s", name)
	}

	msg := Msg{
		Type:    ForwardName,
		Message: name,
	}
	payload, _ := json.Marshal(RAddr)
	msg.Data = payload

	req, err := info.ControlStreamRequest(msg)
	if err != nil {
		logger.Sugar.Error(err)
		return false, err
	}
	if !req.Success {
		return false, fmt.Errorf("[ERROR] SendOpenForwardName err: %s", req.Message)
	}

	return true, nil

}

func (info *Info) SendOpenForwardByLAddrProto(LAddr string, Proto string, RAddr string) (bool, error) {
	if !IsValidIPPort(RAddr) {
		return false, fmt.Errorf("地址不合法:%s", RAddr)
	}

	name := fmt.Sprintf("%s|%s|%s", info.Name, LAddr, Proto)
	if info.HasForward(name) {
		return false, fmt.Errorf("已有正在转发的同名，同对象服务:%s", name)
	}

	msg := Msg{
		Type:    "ForwardServerByLAddrProto",
		Message: name,
	}
	payload, _ := json.Marshal(RAddr)
	msg.Data = payload

	req, err := info.ControlStreamRequest(msg)
	if err != nil {
		logger.Sugar.Error(err)
		return false, err
	}
	if !req.Success {
		return false, fmt.Errorf("[ERROR] SendOpenForwardName err: %s", req.Message)
	}

	return true, nil
}

func (info *Info) Reconnect() error {
	info.reconnectMu.Lock()
	defer info.reconnectMu.Unlock()

	info.mu.Lock()
	currentStatus := info.Status
	info.mu.Unlock()
	if currentStatus == "Online" {
		return nil
	}

	if info.master != nil {
		info.master.mu.Lock()
		masterStatus := info.master.Status
		info.master.mu.Unlock()

		if masterStatus == "Offline" {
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
		err := NatInfoMgr.DirectConnect(info.Addr)
		if err != nil {
			return err
		}
	}
	return nil
}

// StartTunMode 和用户开启一个网段的组网
func (info *Info) StartTunMode(ctx context.Context) error {
	resp, err := info.grpcClient.DoTunMode(ctx,
		&jetty_grpc.BaseRespown{Success: NatInfoMgr.Config.Tun.On})
	if err != nil {
		return err
	}
	if !resp.Success {
		return errors.New("未同时开启 tun 模式")
	}
	PeerName := info.GetName()

	NatInfoMgr.tunMu.Lock()
	defer NatInfoMgr.tunMu.Unlock()

	stream, u, err := info.OpenDataStream()
	if err != nil {
		return err
	}

	ctx2, cancel := context.WithCancel(ctx)

	ipResp, err := info.grpcClient.StartTunMode(ctx2,
		&jetty_grpc.DateStreamRespown{Id: u})
	if err != nil {
		cancel()
		return err
	}

	clientIP := ipResp.VirtualIP
	if clientIP == "" {
		cancel()
		return fmt.Errorf("服务端未返回虚拟 IP")
	}
	logger.Sugar.Infof("从服务端获得虚拟 IP: %s", clientIP)

	dev, err := tun.OpenTun(ctx2, PeerName, clientIP, ipResp.CIDR)
	if err != nil {
		cancel()
		return fmt.Errorf("创建 TUN 失败: %w", err)
	}
	logger.Sugar.Infof("已在 %s 开启 tun", clientIP)
	hostIP := ipResp.Gateway

	_ = tun.RemoveHost(PeerName)
	err = tun.AddHost(hostIP, PeerName)
	if err != nil {
		cancel()
		return err
	}
	logger.Sugar.Infof("已添加解析 %s -> %s", PeerName, hostIP)
	SendNewCoreMsgCh(CoreMsg{Level: 0, Msg: fmt.Sprintf("已添加解析 %s -> %s", PeerName, hostIP)})

	go func() {
		if err := tunnel.Pipe(ctx2, dev, stream); err != nil {
			logger.Sugar.Warnf("tunnel copy err: %s", err)
		}
		cancel()
	}()
	go func() {
		<-ctx2.Done()
		_ = dev.Close()
		_ = tun.RemoveHost(PeerName)
		SendNewCoreMsgCh(CoreMsg{Level: 1, Msg: fmt.Sprintf("已与 %s 断开组网", PeerName)})
	}()

	_, ipNet, err := net.ParseCIDR(ipResp.CIDR)
	if err != nil {
		cancel()
		return err
	}

	NatInfoMgr.AddOccupiedIP(ctx2, ipNet)
	info.SetTun(Tun{
		tunAddr: clientIP,
		dev:     &dev,
		stream:  stream,
		ctx:     ctx2,
		cancel:  cancel,
	})

	return nil
}

func (info *Info) SetTun(tun2 Tun) {
	info.mu.Lock()
	defer info.mu.Unlock()
	info.tun = &tun2
}

func (t *Tun) Close() {
	t.cancel()
}
