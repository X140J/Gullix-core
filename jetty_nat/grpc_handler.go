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
	"core/tun"
	"core/tun/tunnel"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
	"uuid"

	"core/auth"
	"core/jetty_grpc"
	"core/logger"
)

type jettyControlServer struct {
	info *Info
	jetty_grpc.UnimplementedControlServiceServer
}

func (j *jettyControlServer) Test(context.Context, *jetty_grpc.BaseRespown) (*jetty_grpc.BaseRespown, error) {
	return &jetty_grpc.BaseRespown{Success: true}, nil
}

func (j *jettyControlServer) GetPeerInfo(context.Context, *jetty_grpc.Null) (*jetty_grpc.GetPeerInfoRespown, error) {
	masterName := ""
	j.info.mu.Lock()
	defer j.info.mu.Unlock()
	if j.info.master != nil {
		masterName = j.info.master.Name
	}
	return &jetty_grpc.GetPeerInfoRespown{
		Success:    true,
		Name:       NatInfoMgr.Config.Common.Name,
		MasterName: masterName,
		PublicKey:  NatInfoMgr.Config.Key.PublicKey,
	}, nil
}

// GetVersion 返回本节点的构建版本（jetty_api 侧）。
// 任何已建立控制连接的节点都能查询，用于对端之间判断版本是否一致；
// 版本号与 core_api 的 GetVersion 来自同一份 core/version。
func (j *jettyControlServer) GetVersion(context.Context, *jetty_grpc.Null) (*jetty_grpc.VersionInfo, error) {
	v := NatInfoMgr.GetVersionInfo()
	return &jetty_grpc.VersionInfo{
		Version:  v.Version,
		Commit:   v.Commit,
		Date:     v.Date,
		Go:       v.Go,
		Platform: v.Platform,
		Dirty:    v.Dirty,
	}, nil
}

func (j *jettyControlServer) AuthChallenge(c context.Context, r *jetty_grpc.AuthChallengeRequest) (*jetty_grpc.AuthChallengeRespown, error) {
	challengeBytes, err := hex.DecodeString(r.Code)
	if err != nil {
		return &jetty_grpc.AuthChallengeRespown{Success: false}, errors.New("非法的挑战码格式")
	}

	cfg := NatInfoMgr.GetConfig()
	myPrivateKey := cfg.Key.PrivateKey

	signature, err := auth.SignChallenge(myPrivateKey, challengeBytes)
	if err != nil {
		return &jetty_grpc.AuthChallengeRespown{Success: false}, errors.New("内部签名计算失败")
	}

	return &jetty_grpc.AuthChallengeRespown{Success: true, RemoteSig: signature}, nil
}

func (j *jettyControlServer) ToJettyConnect(c context.Context, r *jetty_grpc.ToJettyConnectRequest) (*jetty_grpc.ToJettyConnectRespown, error) {
	info, ok := NatInfoMgr.GetInfoByName(r.TargetName)
	if !ok {
		return &jetty_grpc.ToJettyConnectRespown{Success: false}, errors.New("未找到对象")
	}
	targetinfo := info.ToDTO()
	ctmInfo := j.info.ToDTO()
	timeNow := time.Now().String()
	_, err := info.grpcClient.JettyConnectIncoming(context.Background(), &jetty_grpc.JettyConnectIncomingRequest{
		TargetName: ctmInfo.Name,
		Addr:       ctmInfo.Addr,
		Time:       timeNow,
	})
	if err != nil {
		return &jetty_grpc.ToJettyConnectRespown{Success: false}, errors.New("对方已拒绝连接")
	}

	return &jetty_grpc.ToJettyConnectRespown{Success: true, Addr: targetinfo.Addr, Time: timeNow}, nil
}

func (j *jettyControlServer) JettyConnectIncoming(c context.Context, r *jetty_grpc.JettyConnectIncomingRequest) (*jetty_grpc.JettyConnectIncomingRespown, error) {
	logger.Sugar.Infof("收到连接信息: %s | Addr: %s", r.TargetName, r.Addr)
	addr, err := net.ResolveUDPAddr("udp", r.Addr)
	if err != nil {
		return &jetty_grpc.JettyConnectIncomingRespown{Success: false}, err
	}

	go sendPackage(addr)
	return &jetty_grpc.JettyConnectIncomingRespown{Success: true}, nil
}

func (j *jettyControlServer) GetForwardServers(context.Context, *jetty_grpc.Null) (*jetty_grpc.GetForwardServersRespown, error) {
	fs := NatInfoMgr.GetMyForwardServers()
	var list []*jetty_grpc.ForwardServer
	for _, v := range fs {
		list = append(list, &jetty_grpc.ForwardServer{Name: v.Name, Notice: v.Notice, LAddr: v.LAddr, Proto: v.Proto})
	}

	return &jetty_grpc.GetForwardServersRespown{List: list}, nil
}

func (j *jettyControlServer) GetConnections(context.Context, *jetty_grpc.Null) (*jetty_grpc.GetConnectionsRespown, error) {
	infoList := NatInfoMgr.GetAllConnectionsOrderByName()

	var list []string
	for _, v := range infoList {
		if v.GetStatus() == Offline {
			continue
		}
		list = append(list, v.GetName())
	}

	return &jetty_grpc.GetConnectionsRespown{List: list}, nil
}

func (j *jettyControlServer) DoTunMode(ctx context.Context, r *jetty_grpc.BaseRespown) (*jetty_grpc.BaseRespown, error) {
	if r == nil {
		return &jetty_grpc.BaseRespown{Success: false}, nil
	}

	logger.Sugar.Infof("双方tun开关: %v %v", r.Success, NatInfoMgr.Config.Tun.On)

	if !r.Success || !NatInfoMgr.Config.Tun.On {
		return &jetty_grpc.BaseRespown{Success: false}, nil
	}

	return &jetty_grpc.BaseRespown{Success: true}, nil
}

// StartTunMode
func (j *jettyControlServer) StartTunMode(ctx context.Context,
	r *jetty_grpc.DateStreamRespown) (*jetty_grpc.StartTunModeRespown, error) {

	if !NatInfoMgr.Config.Tun.On {
		return nil, errors.New("未开启TUN模式")
	}

	info := j.info
	supernetCIDR := "10.240.0.0/16"
	poolPrefix := 24

	NatInfoMgr.tunMu.Lock()
	defer NatInfoMgr.tunMu.Unlock()

	pool, cidr, gateway, err := FindAvailableIPPool(supernetCIDR, poolPrefix, NatInfoMgr.GetOccupiedIP())
	if err != nil {
		return nil, errors.New("IPPool创建失败")
	}
	clientID := info.GetName()

	ip, err := pool.Acquire(clientID)
	if err != nil {
		return nil, err
	}

	stream, err := j.info.GetDataStream(r.Id)
	if err != nil {
		pool.Release(clientID)
		return nil, err
	}

	ctx2, cancel2 := context.WithCancel(info.ctx)
	dev, err := tun.OpenTun(ctx2, info.Name, gateway.String(), cidr)
	if err != nil {
		pool.Release(clientID)
		cancel2()
		return nil, err
	}
	ipAddr := ip.String()
	_ = tun.RemoveHost(clientID)
	err = tun.AddHost(ipAddr, clientID)
	if err != nil {
		pool.Release(clientID)
		cancel2()
		_ = tun.RemoveHost(clientID)
		return nil, err
	}
	logger.Sugar.Infof("已添加解析 %s -> %s", clientID, ipAddr)
	SendNewCoreMsgCh(CoreMsg{Level: 0, Msg: fmt.Sprintf("已添加解析 %s -> %s", clientID, ipAddr)})

	ctx3, cancel3 := context.WithCancel(ctx2)
	go func() {
		if err := tunnel.Pipe(ctx3, dev, stream); err != nil {
			cancel3()
			logger.Sugar.Warnf("tun copy err: %s", err)
		}
	}()
	go func() {
		<-ctx3.Done()
		pool.Release(clientID)
		_ = tun.RemoveHost(clientID)
		SendNewCoreMsgCh(CoreMsg{Level: 1, Msg: fmt.Sprintf("已与 %s 断开组网", clientID)})
	}()

	logger.Sugar.Infof("客户端 %s 已分配虚拟 IP: %s", clientID, ip)

	NatInfoMgr.AddIPPool(pool)
	NatInfoMgr.AddOccupiedIP(ctx3, pool.subnet)
	info.SetTun(Tun{
		tunAddr: ipAddr,
		dev:     &dev,
		stream:  stream,
		ctx:     ctx2,
		cancel:  cancel2,
	})

	return &jetty_grpc.StartTunModeRespown{
		CIDR:      cidr,
		Gateway:   gateway.String(),
		VirtualIP: ipAddr,
	}, nil
}

type pubKeyProbe struct {
	UUID       []byte
	FormPubkey string
	ToPubKey   string
	Addr       string
	Time       string
}

type pubKeyProbeMgr struct {
	pubKeys map[string]*pubKeyProbe

	probeTTL time.Duration

	mu sync.Mutex
}

var pubKProbe = &pubKeyProbeMgr{
	pubKeys:  make(map[string]*pubKeyProbe),
	probeTTL: 10 * time.Second,
}

func (j *jettyControlServer) JettyPubConnect(c context.Context, r *jetty_grpc.JettyPubConnectRequest) (*jetty_grpc.JettyPubConnectRespown, error) {
	if j.info == nil || j.info.IsRelay() {
		return nil, errors.New("公钥连接不支持通过中继连接探测")
	}
	logger.Sugar.Infof("收到公钥连接请求:UUID:%s | %s -> %s", r.UUID, r.FormPubkey, r.ToPubKey)
	if r.ToPubKey == "" {
		return nil, errors.New("ToPubKey 为空")
	}
	if r.Addr == "" {
		r.Addr = j.info.Addr.String()
	}

	if pubKProbe.SetIfAbsent(pubKeyProbe{
		UUID:       r.UUID,
		FormPubkey: r.FormPubkey,
		ToPubKey:   r.ToPubKey,
		Addr:       r.Addr,
		Time:       r.Time,
	}) {
		logger.Sugar.Infof("丢去重复请求: %s", r.UUID)
		return nil, errors.New("重复请求")
	}

	go func() {
		tmp, ok := ExtractToPubKeyHistory(r)
		if ok {
			err := tmp.SaveHistoryToTmpJSON()
			if err != nil {
				logger.Sugar.Warnf("记录公钥连接请求失败: %s", err)
				return
			}
		}
	}()

	if j.info != nil && j.info.PublicKey == r.ToPubKey {
		return &jetty_grpc.JettyPubConnectRespown{Addr: j.info.Addr.String()}, nil
	}

	info, ok := NatInfoMgr.GetInfoByPubKey(r.ToPubKey)
	if ok && info != nil && !info.IsRelay() {
		_, err := info.grpcClient.JettyConnectIncoming(c, &jetty_grpc.JettyConnectIncomingRequest{TargetName: j.info.Name, Addr: r.Addr})
		return &jetty_grpc.JettyPubConnectRespown{Addr: info.Addr.String()}, err
	}

	ctx, cancel := context.WithCancel(c)
	defer cancel()
	var Addr chan string
	Addr = make(chan string, 1)
	infos := NatInfoMgr.GetAllConnections()
	go func() {
		var wg sync.WaitGroup
		for _, v := range infos {
			if v == nil || v.Addr == nil || v == j.info || v.IsRelay() {
				continue
			}
			host, _, err := net.SplitHostPort(v.Addr.String())
			if err != nil || isNonPublicIP(net.ParseIP(host)) {
				continue
			}
			wg.Go(func() {
				r, err := v.grpcClient.JettyPubConnect(ctx, r)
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
		if addr != "" {
			return &jetty_grpc.JettyPubConnectRespown{Addr: addr}, nil
		}

	case <-ctx.Done():
		return nil, fmt.Errorf("公钥发现失败：没有在线节点认识目标 %s（请求方=%s）", r.ToPubKey, r.FormPubkey)
	case <-c.Done():
		return nil, errors.New("本节点正在停止服务，已取消公钥发现请求")
	}

	return nil, fmt.Errorf("公钥发现失败：没有在线节点回报目标 %s 的地址", r.ToPubKey)
}

func isNonPublicIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	return ip.IsPrivate() ||
		ip.IsLoopback() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsUnspecified() ||
		ip.IsMulticast()
}

// SetIfAbsent 尝试插入, 返回 true 表示 key 已存在(本次未插入)
func (p *pubKeyProbeMgr) SetIfAbsent(r pubKeyProbe) bool {
	if r.UUID == nil {
		return true
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	s := string(r.UUID)
	if _, ok := p.pubKeys[s]; ok {
		return true
	}

	rr := r
	p.pubKeys[s] = &rr

	time.AfterFunc(p.probeTTL, func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if cur, ok := p.pubKeys[s]; ok && cur == &rr {
			delete(p.pubKeys, s)
		}
	})
	return false
}

func (f *Forward) ToJtDTO() *jetty_grpc.ForwardServer {
	return &jetty_grpc.ForwardServer{
		Name:  f.Name,
		LAddr: f.Info.LAddr,
		RAddr: f.Info.RAddr,
		Proto: f.Info.Proto,
	}
}

func (j *jettyControlServer) StartForward(c context.Context, r *jetty_grpc.ForwardRequest) (*jetty_grpc.ForwardRespown, error) {
	if j.info == nil || j.info.ctx == nil || r == nil || r.Forward == nil {
		return nil, errors.New("无效的转发请求")
	}
	info := j.info
	info.forwardSetupMu.Lock()
	defer info.forwardSetupMu.Unlock()
	setupCtx, stopSetup := context.WithTimeout(c, 5*time.Second)
	defer stopSetup()
	stopNode := context.AfterFunc(info.ctx, stopSetup)
	defer stopNode()
	if err := c.Err(); err != nil {
		return nil, err
	}
	if err := info.ctx.Err(); err != nil {
		return nil, err
	}
	if r.Forward.Proto != "tcp" && r.Forward.Proto != "udp" {
		return nil, errors.New("不支持的转发协议")
	}
	ctx, cancel := context.WithCancel(j.info.ctx)
	committed := false
	defer func() {
		if !committed {
			cancel()
		}
	}()
	fInfo := ForwardInfo{
		LAddr: r.Forward.LAddr,
		RAddr: r.Forward.RAddr,
		Proto: r.Forward.Proto,
	}
	f := &Forward{
		Target: j.info,
		Name:   r.Forward.Name,
		Master: true,
		Info:   fInfo,
		cancel: cancel,
		ctx:    ctx,
	}
	logger.Sugar.Debug(f.forwardLog("收到启用请求"))
	id := r.ForwardId
	if id == "" {
		id = uuid.New().String()
	}
	if until, stopped := info.stoppedForwards[id]; stopped && time.Now().Before(until) {
		return nil, errors.New("转发已取消")
	}
	if _, exists := info.GetForwardByID(id); exists {
		return nil, errors.New("转发 ID 已存在")
	}
	f.UUID = id
	var run func()
	var listener io.Closer

	if f.Info.Proto == "tcp" {
		ln, err := (&net.ListenConfig{}).Listen(setupCtx, "tcp", f.Info.RAddr)
		if err != nil {
			logger.Sugar.Errorf("%s | 原因=%v", f.forwardLog("监听失败"), err)
			return nil, err
		}
		f.Info.RAddr = ln.Addr().String()
		listener = ln
		run = func() { f.RunTCPMaster(info, ln) }
	} else if f.Info.Proto == "udp" {
		packetConn, err := (&net.ListenConfig{}).ListenPacket(setupCtx, "udp", f.Info.RAddr)
		if err != nil {
			logger.Sugar.Errorf("%s | 原因=%v", f.forwardLog("监听失败"), err)
			return nil, err
		}
		udpLn := packetConn.(*net.UDPConn)
		f.Info.RAddr = udpLn.LocalAddr().String()
		listener = udpLn
		run = func() { f.RunUDPMaster(info, udpLn) }
	}
	if err := c.Err(); err != nil {
		_ = listener.Close()
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		_ = listener.Close()
		return nil, err
	}
	info.setForward(id, f)
	committed = true
	info.forwardWorkers.Add(2)
	go func() {
		defer info.forwardWorkers.Done()
		defer f.Stop()
		run()
	}()
	go func() {
		defer info.forwardWorkers.Done()
		<-ctx.Done()
		_ = listener.Close()
		f.Stop()
		logger.Sugar.Info(f.forwardLog("已停止"))
		SendNewDisForwardCh(f)
	}()
	logger.Sugar.Info(f.forwardLog("已启用"))

	return &jetty_grpc.ForwardRespown{ForwardId: []byte(id), RAddr: f.Info.RAddr}, nil
}

func (j *jettyControlServer) ForwardStream(c context.Context, r *jetty_grpc.ForwardStreamRequest) (*jetty_grpc.BaseRespown, error) {
	if j.info == nil || r == nil {
		return nil, errors.New("无效的数据流请求")
	}
	info := j.info

	f, ok := info.GetForwardByID(r.ForwardId)
	if !ok {
		return nil, errors.New("转发已取消或不存在")
	}

	setupCtx, cancel := context.WithCancel(c)
	defer cancel()
	stop := context.AfterFunc(f.context(), cancel)
	defer stop()
	stream, err := info.getDataStream(setupCtx, r.StreamID)
	if err != nil {
		return nil, err
	}

	// Initialize the destination synchronously, then let RunCustomer hand off
	// data copying to background workers before acknowledging this RPC.
	if err := f.runCustomer(setupCtx, stream); err != nil {
		return nil, fmt.Errorf("初始化转发目标失败: %w", err)
	}

	return &jetty_grpc.BaseRespown{Success: true}, nil
}

func (j *jettyControlServer) ToRelayRequest(c context.Context, r *jetty_grpc.RelayRequest) (*jetty_grpc.BaseRespown, error) {
	if r == nil || j.info == nil {
		return nil, errors.New("无效中继请求")
	}
	m := GetManager()
	if m == nil || m.Config == nil {
		return nil, errors.New("节点管理器未初始化")
	}
	source := j.info.GetPubKey()
	if source == "" || !m.currentOnlinePeer(j.info) {
		return nil, errors.New("中继请求必须来自在线节点")
	}
	if r.FromPubKey != "" && r.FromPubKey != source {
		return nil, errors.New("中继请求的源节点身份不匹配")
	}
	info, ok := m.GetInfoByPubKey(r.ToPubKey)
	if r.RequireDirect && (!directOnlinePeer(j.info) || !ok || !directOnlinePeer(info) || info == j.info) {
		return nil, errors.New("自动中继只允许两端均为在线直连节点")
	}
	if !m.currentOnlinePeer(info) {
		err := m.toPubKeyConnect(c, r.ToPubKey)
		if err != nil {
			return &jetty_grpc.BaseRespown{Success: false}, fmt.Errorf("中继未成功连接请求目标: %s", err)
		}
		info, ok = m.GetInfoByPubKey(r.ToPubKey)
		if !ok || !m.currentOnlinePeer(info) {
			return nil, errors.New("中继无效目标")
		}
	}
	if info == j.info {
		return nil, errors.New("中继源节点和目标节点不能相同")
	}
	f, ok := j.info.GetForwardByID(r.ForwardId)
	if !ok {
		return nil, fmt.Errorf("未找到转发: %s", r.ForwardId)
	}
	setupCtx, cancel := context.WithCancel(c)
	defer cancel()
	stop := context.AfterFunc(f.context(), cancel)
	defer stop()

	forward := &Forward{
		Name: fmt.Sprintf("%s-relay->%s", m.Config.Key.PublicKey, r.ToPubKey),
		Info: ForwardInfo{
			LAddr: f.Info.RAddr,
			RAddr: "127.0.0.1:0",
			Proto: "udp",
		},
	}
	id, err := info.startForward(setupCtx, forward)
	if err != nil {
		return nil, fmt.Errorf("向目标开启中继失败: %s", err)
	}
	// 两段中继共同拥有一条逻辑链路；任意一段结束都回收另一段及两端索引。
	j.info.forwardWorkers.Add(1)
	go func() {
		defer j.info.forwardWorkers.Done()
		select {
		case <-f.context().Done():
		case <-forward.context().Done():
		}
		m.forgetRelaySession(forward)
		f.Stop()
		forward.Stop()
		_ = info.requestStopForward(id)
		_ = j.info.requestStopForward(f.UUID)
	}()

	response, err := info.grpcClient.RelayConnectIncoming(setupCtx, &jetty_grpc.RelayConnectIncomingRequest{ForwardId: id, SourcePubKey: source})
	if err == nil && (response == nil || !response.Success) {
		err = errors.New("目标未确认中继连接")
	}
	if err != nil {
		info.stopRemoteForward(id)
		return nil, fmt.Errorf("目标出错: %s", err)
	}
	if !m.recordRelaySession(relaySession{source: source, target: info.GetPubKey(), sourceLeg: f, targetLeg: forward}) {
		return nil, errors.New("中继转发已关闭")
	}

	return &jetty_grpc.BaseRespown{Success: true}, nil
}

func (j *jettyControlServer) RelayConnectIncoming(c context.Context, r *jetty_grpc.RelayConnectIncomingRequest) (*jetty_grpc.BaseRespown, error) {
	if j.info == nil || r == nil {
		return nil, errors.New("无效中继请求")
	}
	m := GetManager()
	via := j.info.GetPubKey()
	if m == nil || !m.currentOnlinePeer(j.info) || via == "" {
		return nil, errors.New("中继请求必须来自在线节点")
	}
	f, ok := j.info.GetForwardByID(r.ForwardId)
	if !ok {
		return nil, fmt.Errorf("未找到对应转发: %s", r.ForwardId)
	}

	addr, err := net.ResolveUDPAddr("udp", f.Info.RAddr)
	if err != nil {
		return nil, fmt.Errorf("RAddr %s 出错: %s", f.Info.RAddr, err)
	}

	_, err = m.dialAndRegister(c, addr, &relayPath{peer: r.SourcePubKey, via: via, forward: f})
	if err != nil {
		return nil, fmt.Errorf("连接失败: %s", err)
	}

	return &jetty_grpc.BaseRespown{Success: true}, nil
}
