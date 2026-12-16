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
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"sync"
	"time"
	"uuid"

	"core/auth"
	"core/jetty_grpc"
	"core/logger"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type jettyControlServer struct {
	info *Info
	jetty_grpc.UnimplementedControlServiceServer
}

func (j *jettyControlServer) Test(context.Context, *jetty_grpc.BaseRespown) (*jetty_grpc.BaseRespown, error) {
	return &jetty_grpc.BaseRespown{Success: true}, nil
}

func (j *jettyControlServer) GetPeerInfo(context.Context, *jetty_grpc.Null) (*jetty_grpc.GetPeerInfoRespown, error) {
	j.info.authMu.Lock()
	defer j.info.authMu.Unlock()
	if j.info.peerInfoSent {
		return nil, errors.New("握手信息已获取")
	}
	j.info.peerInfoSent = true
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
	code := r.GetCode()
	if len(code) != hex.EncodedLen(authPayloadSize) {
		return nil, status.Error(codes.InvalidArgument, "非法的挑战码格式")
	}
	payload, err := hex.DecodeString(code)
	if err != nil || len(payload) != authPayloadSize {
		return &jetty_grpc.AuthChallengeRespown{Success: false}, errors.New("非法的挑战码格式")
	}
	j.info.authMu.Lock()
	defer j.info.authMu.Unlock()
	if !j.info.peerInfoSent {
		return &jetty_grpc.AuthChallengeRespown{Success: false}, errors.New("握手信息尚未获取")
	}
	if len(j.info.authChallenge) != 0 {
		if subtle.ConstantTimeCompare(payload, j.info.authChallenge) == 1 {
			return &jetty_grpc.AuthChallengeRespown{Success: true, RemoteSig: j.info.authSignature}, nil
		}
		return &jetty_grpc.AuthChallengeRespown{Success: false}, errors.New("此连接已处理过身份挑战")
	}

	cfg := NatInfoMgr.GetConfig()
	myPrivateKey := cfg.Key.PrivateKey
	exporter, err := j.info.authExporter()
	if err != nil || subtle.ConstantTimeCompare(payload[authChallengeSize:authChallengeSize+authExporterSize], exporter) != 1 {
		return &jetty_grpc.AuthChallengeRespown{Success: false}, errors.New("挑战码与当前连接不匹配")
	}
	digest, err := authChallengeDigest(payload, cfg.Key.PublicKey)
	if err != nil {
		return &jetty_grpc.AuthChallengeRespown{Success: false}, errors.New("非法的挑战码格式")
	}

	signature, err := auth.SignChallenge(myPrivateKey, digest)
	if err != nil {
		return &jetty_grpc.AuthChallengeRespown{Success: false}, errors.New("内部签名计算失败")
	}
	j.info.authChallenge = append([]byte(nil), payload...)
	j.info.authSignature = signature

	return &jetty_grpc.AuthChallengeRespown{Success: true, RemoteSig: signature}, nil
}

func (j *jettyControlServer) AwaitPeerApproval(ctx context.Context, _ *jetty_grpc.Null) (*jetty_grpc.BaseRespown, error) {
	select {
	case <-j.info.localApproved:
		return &jetty_grpc.BaseRespown{Success: true}, nil
	case <-j.info.ctx.Done():
		return nil, j.info.ctx.Err()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (j *jettyControlServer) ToJettyConnect(c context.Context, r *jetty_grpc.ToJettyConnectRequest) (*jetty_grpc.ToJettyConnectRespown, error) {
	if r == nil || !j.info.peerAuthorized() {
		return nil, status.Error(codes.PermissionDenied, "对端未获准请求连接")
	}
	info, ok := NatInfoMgr.GetInfoByName(r.TargetName)
	if !ok {
		return &jetty_grpc.ToJettyConnectRespown{Success: false}, errors.New("未找到对象")
	}
	targetinfo := info.ToDTO()
	ctmInfo := j.info.ToDTO()
	timeNow := time.Now().String()
	ctx, cancel := context.WithTimeout(c, peerHandshakeTimeout)
	defer cancel()
	_, err := info.grpcClient.JettyConnectIncoming(ctx, &jetty_grpc.JettyConnectIncomingRequest{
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
	m := GetManager()
	if r == nil || !j.info.peerAuthorized() || m == nil || !m.Config.IsKeyAllowed(j.info.GetPubKey()) {
		return nil, status.Error(codes.PermissionDenied, "仅允许受信节点发送打洞通知")
	}
	source, ok := j.info.Addr.(*net.UDPAddr)
	endpoint, err := netip.ParseAddrPort(r.Addr)
	if !ok || err != nil || !allowsPunchDestination(source.AddrPort().Addr(), endpoint) {
		return nil, status.Error(codes.InvalidArgument, "无效的打洞目标地址")
	}
	if !j.info.allowPunch(time.Now()) {
		return nil, status.Error(codes.ResourceExhausted, "打洞通知过于频繁")
	}
	go sendPackage(net.UDPAddrFromAddrPort(endpoint))
	return &jetty_grpc.JettyConnectIncomingRespown{Success: true}, nil
}

func allowsPunchDestination(source netip.Addr, endpoint netip.AddrPort) bool {
	addr := endpoint.Addr().Unmap()
	if !source.IsValid() || endpoint.Port() == 0 || addr.Zone() != "" {
		return false
	}
	if addr.IsLoopback() {
		return source.Unmap().IsLoopback()
	}
	return addr.IsGlobalUnicast() && (!addr.IsPrivate() || source.Unmap().IsPrivate())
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

func (j *jettyControlServer) DoTunMode(_ context.Context, r *jetty_grpc.BaseRespown) (*jetty_grpc.BaseRespown, error) {
	m := GetManager()
	allowed := r.GetSuccess() && j.info.peerAuthorized() && m != nil && m.Config != nil && m.Config.allowsTunJoin(j.info.GetPubKey())
	return &jetty_grpc.BaseRespown{Success: allowed}, nil
}

func (j *jettyControlServer) StartTunMode(ctx context.Context, r *jetty_grpc.DateStreamRespown) (*jetty_grpc.StartTunModeRespown, error) {
	info := j.info
	m := GetManager()
	if r == nil || !info.peerAuthorized() || m == nil || m.Config == nil {
		return nil, status.Error(codes.PermissionDenied, "对端未获准使用 TUN 组网")
	}
	m.tunMu.Lock()
	defer m.tunMu.Unlock()
	if !m.Config.allowsTunJoin(info.GetPubKey()) {
		return nil, status.Error(codes.PermissionDenied, "对端未获准使用 TUN 组网")
	}
	if info.tunActive() {
		return nil, status.Error(codes.AlreadyExists, "此设备已有活跃的 TUN 连接")
	}

	pool, cidr, gateway, err := FindAvailableIPPool(tunSupernet, tunPoolPrefix, m.GetOccupiedIP())
	if err != nil {
		return nil, fmt.Errorf("IPPool 创建失败: %w", err)
	}
	clientID := info.tunHostName()
	ip, err := pool.Acquire(clientID)
	if err != nil {
		return nil, err
	}
	stream, err := info.getDataStream(ctx, r.Id)
	if err != nil {
		pool.Release(clientID)
		return nil, err
	}

	tunCtx, cancel := context.WithCancel(info.ctx)
	context.AfterFunc(tunCtx, func() { abortDataStream(stream) })
	committed := false
	defer func() {
		if !committed {
			cancel()
			pool.Release(clientID)
		}
	}()
	dev, err := tun.OpenTun(tunCtx, clientID, gateway.String(), cidr)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ipAddr := ip.String()
	_ = tun.RemoveHost(clientID)
	if err := tun.AddHost(ipAddr, clientID); err != nil {
		return nil, err
	}
	logger.Sugar.Infof("已添加解析 %s -> %s", clientID, ipAddr)
	SendNewCoreMsgCh(CoreMsg{Level: 0, Msg: fmt.Sprintf("已添加解析 %s -> %s", clientID, ipAddr)})

	m.AddIPPool(pool)
	m.AddOccupiedIP(tunCtx, pool.subnet)
	info.SetTun(Tun{tunAddr: ipAddr, dev: &dev, stream: stream, ctx: tunCtx, cancel: cancel})
	committed = true
	go func() {
		defer cancel()
		if err := tunnel.Pipe(tunCtx, dev, stream); err != nil {
			logger.Sugar.Warnf("tun copy err: %s", err)
		}
	}()
	go func() {
		<-tunCtx.Done()
		pool.Release(clientID)
		_ = tun.RemoveHost(clientID)
		SendNewCoreMsgCh(CoreMsg{Level: 1, Msg: fmt.Sprintf("已与 %s 断开组网", clientID)})
	}()
	return &jetty_grpc.StartTunModeRespown{CIDR: cidr, Gateway: gateway.String(), VirtualIP: ipAddr}, nil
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
	if !info.peerAuthorized() {
		return nil, status.Error(codes.FailedPrecondition, "对端身份尚未准入")
	}
	if len(r.ForwardId) > 128 || len(r.Forward.Name) > 256 || !IsValidIPPort(r.Forward.LAddr) {
		return nil, status.Error(codes.InvalidArgument, "无效的转发参数")
	}
	fInfo := ForwardInfo{
		LAddr: r.Forward.LAddr,
		RAddr: r.Forward.RAddr,
		Proto: r.Forward.Proto,
	}
	listenAddr, err := netip.ParseAddrPort(fInfo.RAddr)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "无效的转发监听地址")
	}
	relay := fInfo.relayRequest()
	if !relay {
		m := GetManager()
		if m == nil || m.Config == nil || !m.Config.allowsForward(info.GetPubKey(), fInfo.RAddr, fInfo.Proto, true) {
			return nil, status.Error(codes.PermissionDenied, "对端未获准在此地址和端口监听")
		}
	}
	var active, relays int
	for _, forward := range info.snapshotForwards() {
		if forward.Master {
			active++
			if forward.relay {
				relays++
			}
		}
	}
	if active >= maxPeerListeners || relay && relays >= maxPeerRelayListeners {
		return nil, status.Error(codes.ResourceExhausted, "此对端的监听数量已达上限")
	}
	if remoteListenerCount.Add(1) > maxRemoteListeners {
		remoteListenerCount.Add(-1)
		return nil, status.Error(codes.ResourceExhausted, "节点的对端监听数量已达上限")
	}
	ctx, cancel := context.WithCancel(info.ctx)
	committed := false
	defer func() {
		if !committed {
			cancel()
			remoteListenerCount.Add(-1)
		}
	}()
	f := &Forward{
		Target: j.info,
		Name:   r.Forward.Name,
		Master: true,
		relay:  relay,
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

	// Bind only the address family covered by the permission rule.
	network := f.Info.Proto + "6"
	if listenAddr.Addr().Is4() {
		network = f.Info.Proto + "4"
	}
	if f.Info.Proto == "tcp" {
		ln, err := (&net.ListenConfig{}).Listen(setupCtx, network, f.Info.RAddr)
		if err != nil {
			logger.Sugar.Errorf("%s | 原因=%v", f.forwardLog("监听失败"), err)
			return nil, err
		}
		f.Info.RAddr = ln.Addr().String()
		listener = ln
		run = func() { f.RunTCPMaster(info, ln) }
	} else if f.Info.Proto == "udp" {
		packetConn, err := (&net.ListenConfig{}).ListenPacket(setupCtx, network, f.Info.RAddr)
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
	if relay {
		timer := time.AfterFunc(relayActivationTimeout, func() {
			if f.relayClaimed.CompareAndSwap(false, true) {
				f.Stop()
			}
		})
		context.AfterFunc(ctx, func() { timer.Stop() })
	}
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
		remoteListenerCount.Add(-1)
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
	if !ok || f.Master {
		return nil, status.Error(codes.PermissionDenied, "数据流只能使用已建立的目标侧转发")
	}
	if err := info.checkForwardDial(f); err != nil {
		return nil, status.Error(codes.PermissionDenied, err.Error())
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
	if r.FromPubKey != "" && r.FromPubKey != source || !isAutoConnPubKey(r.ToPubKey) {
		return nil, errors.New("中继请求的源节点或目标身份无效")
	}
	info, ok := m.GetInfoByPubKey(r.ToPubKey)
	if r.RequireDirect && (!directOnlinePeer(j.info) || !ok || !directOnlinePeer(info) || info == j.info) {
		return nil, errors.New("自动中继只允许两端均为在线直连节点")
	}
	f, ok := j.info.GetForwardByID(r.ForwardId)
	if !ok || !f.claimRelay() {
		return nil, errors.New("中继入口无效、已使用或已过期")
	}
	completed := false
	defer func() {
		if !completed {
			f.Stop()
		}
	}()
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
	setupCtx, cancel := context.WithCancel(c)
	defer cancel()
	stop := context.AfterFunc(f.context(), cancel)
	defer stop()

	forward := &Forward{
		Name:  fmt.Sprintf("%s-relay->%s", m.Config.Key.PublicKey, r.ToPubKey),
		relay: true,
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

	completed = true
	return &jetty_grpc.BaseRespown{Success: true}, nil
}

func (j *jettyControlServer) RelayConnectIncoming(c context.Context, r *jetty_grpc.RelayConnectIncomingRequest) (*jetty_grpc.BaseRespown, error) {
	if j.info == nil || r == nil {
		return nil, errors.New("无效中继请求")
	}
	m := GetManager()
	via := j.info.GetPubKey()
	if m == nil || !m.currentOnlinePeer(j.info) || via == "" || !isAutoConnPubKey(r.SourcePubKey) {
		return nil, errors.New("中继请求必须来自在线节点")
	}
	f, ok := j.info.GetForwardByID(r.ForwardId)
	if !ok || !relayLoopback(f.Info.RAddr) || !f.claimRelay() {
		return nil, errors.New("中继入口无效、已使用或已过期")
	}

	addr, err := net.ResolveUDPAddr("udp", f.Info.RAddr)
	if err != nil {
		f.Stop()
		return nil, err
	}
	_, err = m.dialAndRegister(c, addr, "", &relayPath{peer: r.SourcePubKey, via: via, forward: f})
	if err != nil {
		f.Stop()
		return nil, fmt.Errorf("连接失败: %w", err)
	}

	return &jetty_grpc.BaseRespown{Success: true}, nil
}
