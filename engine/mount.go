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

package engine

import (
	"context"
	"core/core_grpc"
	JettyNat "core/jetty_nat"
	"core/logger"
	"errors"
	"fmt"
	"net"
	"time"
	"uuid"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	ErrNotFound = errors.New("未找到用户")
)

type CoreGrpcServer struct {
	coreMgr *JettyNat.NatInfoManager
	core_grpc.UnimplementedCoreEngineServer
	reg   *JettyNat.Registry
	queue *JettyNat.ConnQueue
}

func NewCoreGrpcServer(core *JettyNat.NatInfoManager) *CoreGrpcServer {
	s := &CoreGrpcServer{coreMgr: core, reg: JettyNat.NewRegistry()}
	// 队列把需要外部裁决的事件（节点身份授权 / 转发连接授权）串行化转发给订阅者，
	// 提供有界并发、排队超时、拉黑与统计，防止未授权连接洪泛打爆判断 RPC。
	s.queue = JettyNat.New(s.judge, JettyNat.Options{})
	s.queue.Start()
	if core != nil {
		JettyNat.SetConnApprover(s)
	}
	return s
}

// judge 把队列里的 Payload 转发给订阅者并等待裁决。
func (s *CoreGrpcServer) judge(ctx context.Context, p JettyNat.Payload) (JettyNat.Verdict, error) {
	allow, write, err := s.Decide(ctx, p.ID, p.RemoteAddr, p.Meta)
	if err != nil {
		return JettyNat.Verdict{}, err
	}
	return JettyNat.Verdict{Allow: allow, Write: write}, nil
}

// Approve 实现 JettyNat.ConnApprover：把节点身份授权请求入队并等待订阅者裁决。
func (s *CoreGrpcServer) Approve(ctx context.Context, req JettyNat.ApproveRequest) (JettyNat.ApproveResult, error) {
	verdict, err := s.queue.Enqueue(ctx, JettyNat.Payload{
		ID:         req.PubKey,
		RemoteAddr: req.Addr,
		Meta: map[string]string{
			"pub_key": req.PubKey,
			"name":    req.Name,
			"addr":    req.Addr,
		},
	})
	if err != nil {
		return JettyNat.ApproveResult{}, err
	}
	return JettyNat.ApproveResult{Allow: verdict.Allow, Write: verdict.Write}, nil
}

func (s *CoreGrpcServer) GetConnectionMap(ctx context.Context, _ *core_grpc.NullRequest) (*core_grpc.CoreConnectionMapResponse, error) {
	if s.coreMgr == nil {
		return nil, status.Error(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}
	cfg := s.coreMgr.GetConfig()
	if cfg == nil {
		return nil, status.Error(codes.Unavailable, "节点配置尚未就绪，请稍候...")
	}
	topology, err := s.coreMgr.GetConnectionMap(ctx)
	if err != nil {
		return nil, err
	}
	localKey := cfg.Key.PublicKey
	names := make(map[string]string)
	for _, peer := range s.coreMgr.GetAllConnections() {
		if peer != nil {
			names[peer.GetPubKey()] = peer.GetName()
		}
	}
	names[localKey] = cfg.Common.Name
	return &core_grpc.CoreConnectionMapResponse{LocalPubKey: localKey, Topology: topology, PeerNames: names}, nil
}

func (s *CoreGrpcServer) GetAllConnections(context.Context, *core_grpc.GetAllConnectionsRequest) (*core_grpc.GetAllConnectionsResponse, error) {
	if s.coreMgr == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	list := s.coreMgr.GetAllConnectionsOrderByName()
	var listDTO []*core_grpc.InfoDTO
	for _, v := range list {
		listDTO = append(listDTO, v.ToDTO())
	}

	return &core_grpc.GetAllConnectionsResponse{List: listDTO, Total: int32(len(list))}, nil
}
func (s *CoreGrpcServer) GetOnForwardServers(context.Context, *core_grpc.GetOnForwardServersRequest) (*core_grpc.GetOnForwardServersResponse, error) {
	list := s.coreMgr.GetAllOnForWardServers()
	var listDTO []*core_grpc.ForwardDTO
	for _, v := range list {
		listDTO = append(listDTO, v.ToDTO())
	}

	return &core_grpc.GetOnForwardServersResponse{List: listDTO, Total: int32(len(list))}, nil
}
func (s *CoreGrpcServer) GetCoreConfig(context.Context, *core_grpc.GetCoreConfigRequest) (*core_grpc.GetCoreConfigResponse, error) {
	if s.coreMgr == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	cfg := s.coreMgr.GetConfig()
	return &core_grpc.GetCoreConfigResponse{Success: true, Data: cfg.DTO()}, nil
}
func (s *CoreGrpcServer) GetInfoByName(c context.Context, r *core_grpc.GetInfoByNameRequest) (*core_grpc.GetInfoByNameResponse, error) {
	if s.coreMgr == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	info, ok := s.coreMgr.GetInfoByName(r.Name)
	if !ok {
		return &core_grpc.GetInfoByNameResponse{Success: false}, ErrNotFound
	}

	return &core_grpc.GetInfoByNameResponse{Success: true, Data: info.ToDTO()}, nil
}

func (s *CoreGrpcServer) GetInfoByPubKey(c context.Context, r *core_grpc.GetInfoByPubKeyRequest) (*core_grpc.GetInfoByNameResponse, error) {
	if s.coreMgr == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	info, ok := s.coreMgr.GetInfoByPubKey(r.PubKey)
	if !ok {
		return &core_grpc.GetInfoByNameResponse{Success: false}, ErrNotFound
	}

	return &core_grpc.GetInfoByNameResponse{Success: true, Data: info.ToDTO()}, nil
}
func (s *CoreGrpcServer) GetInfoConnections(c context.Context, r *core_grpc.GetInfoByNameRequest) (*core_grpc.GetInfoConnectionsResponse, error) {
	if s.coreMgr == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	info, ok := s.coreMgr.GetInfoByName(r.Name)
	if !ok {
		return nil, ErrNotFound
	}
	list := info.GetConnectionsList()

	return &core_grpc.GetInfoConnectionsResponse{Success: true, List: list}, nil
}
func (s *CoreGrpcServer) GetInfoForwards(c context.Context, r *core_grpc.GetInfoByNameRequest) (*core_grpc.GetInfoForwardsResponse, error) {
	if s.coreMgr == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	info, ok := s.coreMgr.GetInfoByName(r.Name)
	if !ok {
		return nil, ErrNotFound
	}

	servers, err := info.GetForwardServers()
	if err != nil {
		return nil, err
	}
	var list []*core_grpc.ForwardServerDTO
	for _, v := range servers {
		list = append(list, v.DTO())
	}

	return &core_grpc.GetInfoForwardsResponse{Success: true, List: list}, nil
}
func (s *CoreGrpcServer) GetInfoOnForwards(c context.Context, r *core_grpc.GetInfoByNameRequest) (*core_grpc.GetInfoOnForwardsResponse, error) {
	if s.coreMgr == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	info, ok := s.coreMgr.GetInfoByName(r.Name)
	if !ok {
		return nil, ErrNotFound
	}

	list := info.GetOnForwardServer()

	return &core_grpc.GetInfoOnForwardsResponse{Success: true, List: list}, nil
}

func (s *CoreGrpcServer) GetInfoNetStatus(c context.Context, r *core_grpc.GetInfoByPubKeyRequest) (*core_grpc.NetStatusRespown, error) {
	info, ok := s.coreMgr.GetInfoByPubKey(r.PubKey)
	if !ok {
		return nil, ErrNotFound
	}

	up, down, lost := info.GetTotalTraffic()

	return &core_grpc.NetStatusRespown{
		BytesSent:     up,
		BytesReceived: down,
		LossRate:      lost,
	}, nil
}

func (s *CoreGrpcServer) SetNewForward(c context.Context, r *core_grpc.SetNewForwardRequest) (*core_grpc.BaseResponse, error) {
	if s.coreMgr == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	err := s.coreMgr.SetNewForward(r.IP, r.Proto, r.Notice, r.Ports...)
	if err != nil {
		return &core_grpc.BaseResponse{Success: false, Message: err.Error()}, err
	}
	return &core_grpc.BaseResponse{Success: true}, nil
}

func (s *CoreGrpcServer) StopOnForwardServer(c context.Context, r *core_grpc.StopOnForwardServerRequest) (*core_grpc.BaseResponse, error) {
	if s.coreMgr == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	info, ok := s.coreMgr.GetInfoByName(r.InfoName)
	if !ok {
		return nil, ErrNotFound
	}

	err := info.StopForwardByID(r.UUID)
	if err != nil {
		return nil, err
	}
	return &core_grpc.BaseResponse{Success: true}, nil
}
func (s *CoreGrpcServer) DeleteForward(c context.Context, r *core_grpc.DeleteForwardServerRequest) (*core_grpc.BaseResponse, error) {

	err := s.coreMgr.DeleteForwardServerByName(r.ForwardName...)
	if err != nil {
		return nil, err
	}

	return &core_grpc.BaseResponse{Success: true}, nil
}

func (s *CoreGrpcServer) AddWhitelistPubKey(c context.Context, r *core_grpc.AddWhitelistPubKeyRequest) (*core_grpc.BaseResponse, error) {
	err := s.coreMgr.AddWhitelistPubKey(r.Pubkey, r.Node)
	if err != nil {
		return &core_grpc.BaseResponse{Success: false, Message: err.Error()}, err
	}

	return &core_grpc.BaseResponse{Success: true}, nil
}

func (s *CoreGrpcServer) CloseCore(context.Context, *core_grpc.GetAllConnectionsRequest) (*core_grpc.BaseResponse, error) {
	if s.coreMgr == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	// 原实现是 `CoreManager.Ctx.Done()`：只是取了一下 channel，没有任何关闭效果。
	// 这里改为真正触发取消，释放 QUIC 监听与所有连接。
	go func() {
		logger.Sugar.Info("收到 gRPC 关闭指令，正在释放核心资源...")
		s.coreMgr.Stop()
	}()

	return &core_grpc.BaseResponse{Success: true}, nil
}

func (s *CoreGrpcServer) DirectConnect(c context.Context, r *core_grpc.DirectConnectRequest) (*core_grpc.BaseResponse, error) {
	if s.coreMgr == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}
	addr, err := net.ResolveUDPAddr("udp", r.Addr)
	if err != nil {
		return &core_grpc.BaseResponse{Success: false, Message: fmt.Sprintf("目标地址 %q 无法解析: %v", r.Addr, err)}, err
	}

	_, err = s.coreMgr.DirectConnect(addr)
	if err != nil {
		return &core_grpc.BaseResponse{Success: false, Message: fmt.Sprintf("直连 %s 失败: %v", r.Addr, err)}, err
	}

	return &core_grpc.BaseResponse{Success: true}, err
}
func (s *CoreGrpcServer) JettyConnect(c context.Context, r *core_grpc.JettyConnectRequest) (*core_grpc.BaseResponse, error) {
	info, ok := s.coreMgr.GetInfoByName(r.From)
	if !ok {
		return &core_grpc.BaseResponse{Success: false, Message: fmt.Sprintf("未找到接应节点 %q（该节点不在当前连接列表中）", r.From)}, errors.New("未找到接应对象")
	}
	err := info.JettyConnect(r.Target)
	if err != nil {
		return &core_grpc.BaseResponse{Success: false}, err
	}
	return &core_grpc.BaseResponse{Success: true}, nil
}
func (s *CoreGrpcServer) DisconnectInfoByName(c context.Context, r *core_grpc.GetInfoByNameRequest) (*core_grpc.BaseResponse, error) {
	info, ok := s.coreMgr.GetInfoByName(r.Name)
	if !ok {
		return &core_grpc.BaseResponse{Success: false, Message: ErrNotFound.Error()}, ErrNotFound
	}
	err := info.Close()
	if err != nil {
		return &core_grpc.BaseResponse{Success: false, Message: err.Error()}, err
	}
	return &core_grpc.BaseResponse{Success: true}, nil
}

func (s *CoreGrpcServer) RemoveInfoByName(c context.Context, r *core_grpc.GetInfoByNameRequest) (*core_grpc.BaseResponse, error) {
	info, ok := s.coreMgr.GetInfoByName(r.Name)
	if !ok {
		return &core_grpc.BaseResponse{Success: false, Message: ErrNotFound.Error()}, ErrNotFound
	}
	err := info.Remove()
	if err != nil {
		return nil, err
	}
	return &core_grpc.BaseResponse{Success: true}, nil
}

func (s *CoreGrpcServer) ReconnectInfoByName(c context.Context, r *core_grpc.GetInfoByNameRequest) (*core_grpc.BaseResponse, error) {
	info, ok := s.coreMgr.GetInfoByName(r.Name)
	if !ok {
		return &core_grpc.BaseResponse{Success: false, Message: ErrNotFound.Error()}, ErrNotFound
	}
	err := info.Reconnect()
	if err != nil {
		return nil, err
	}
	return &core_grpc.BaseResponse{Success: true}, nil
}

// 订阅类

func (*CoreGrpcServer) SubscribeConnect(r *core_grpc.SubscribeConnectRequest, stream grpc.ServerStreamingServer[core_grpc.InfoConnected]) error {
	ch := JettyNat.NewConnectCh.Subscribe()
	disCh := JettyNat.NewDisconnectCh.Subscribe()
	defer JettyNat.NewConnectCh.Unsubscribe(ch)
	defer JettyNat.NewDisconnectCh.Unsubscribe(disCh)

	for {
		select {
		case info := <-ch:
			err := stream.Send(&core_grpc.InfoConnected{Info: info.ToDTO(), IsConnect: true})
			if err != nil {
				return err
			}
		case info := <-disCh:
			err := stream.Send(&core_grpc.InfoConnected{Info: info.ToDTO(), IsConnect: false})
			if err != nil {
				return err
			}
		case <-stream.Context().Done():
			return nil
		}
	}
}

func (*CoreGrpcServer) SubscribeForward(r *core_grpc.SubscribeConnectRequest, stream grpc.ServerStreamingServer[core_grpc.NewForwardMsg]) error {
	ch := JettyNat.NewForwardCh.Subscribe()
	disCh := JettyNat.NewDisForwardCh.Subscribe()
	defer JettyNat.NewForwardCh.Unsubscribe(ch)
	defer JettyNat.NewDisForwardCh.Unsubscribe(disCh)

	for {
		select {
		case v := <-ch:
			err := stream.Send(&core_grpc.NewForwardMsg{Forward: v.ToDTO(), IsStart: true})
			if err != nil {
				return err
			}
		case v := <-disCh:
			err := stream.Send(&core_grpc.NewForwardMsg{Forward: v.ToDTO(), IsStart: false})
			if err != nil {
				return err
			}
		case <-stream.Context().Done():
			return nil
		}
	}
}

func (*CoreGrpcServer) SubscribeCurrentSpeed(c *core_grpc.SubscribeConnectRequest, stream grpc.ServerStreamingServer[core_grpc.CurrentSpeedMsg]) error {
	ch := JettyNat.CurrentSpeedCh.Subscribe()
	defer JettyNat.CurrentSpeedCh.Unsubscribe(ch)

	for {
		select {
		case v := <-ch:
			err := stream.Send(&core_grpc.CurrentSpeedMsg{Up: v.CurrentTxSpeed, Down: v.CurrentRxSpeed})
			if err != nil {
				return err
			}
		case <-stream.Context().Done():
			return nil
		}
	}
}

func (*CoreGrpcServer) SubscribeCoreMsg(r *core_grpc.SubscribeConnectRequest, stream grpc.ServerStreamingServer[core_grpc.CoreMsg]) error {
	ch := JettyNat.NewCoreMsgCh.Subscribe()
	defer JettyNat.NewCoreMsgCh.Unsubscribe(ch)

	for {
		select {
		case v := <-ch:
			err := stream.Send(&core_grpc.CoreMsg{
				Level:   v.Level,
				Message: v.Msg,
			})
			if err != nil {
				return err
			}
		case <-stream.Context().Done():
			return nil
		}
	}
}

func (s *CoreGrpcServer) GetViewInfo(context.Context, *core_grpc.NullRequest) (*core_grpc.GetViewInfoResponse, error) {
	network := s.coreMgr.GetNetworkDiagnostic()
	return &core_grpc.GetViewInfoResponse{
		OnForwardNum:      int32(len(s.coreMgr.GetAllOnForWardServers())),
		ConnectionNum:     int32(len(s.coreMgr.GetAllConnections())),
		Network:           network.Summary(),
		NetworkDiagnostic: s.coreMgr.NetworkDiagnosticDTO(),
	}, nil
}

// GetVersion 返回本核心二进制的构建版本（core_api 侧）。
// 版本来自 core/version，发布构建由 -ldflags 注入，本地构建回退到 VCS 信息；
// 桌面端据此展示版本并在替换核心后判断是否需要提示一致性。
func (s *CoreGrpcServer) GetVersion(context.Context, *core_grpc.NullRequest) (*core_grpc.GetVersionResponse, error) {
	v := s.coreMgr.GetVersionInfo()
	return &core_grpc.GetVersionResponse{
		Version:  v.Version,
		Commit:   v.Commit,
		Date:     v.Date,
		Go:       v.Go,
		Platform: v.Platform,
		Dirty:    v.Dirty,
	}, nil
}

func (s *CoreGrpcServer) StartTunMode(ctx context.Context, m *core_grpc.GetInfoByNameRequest) (*core_grpc.BaseResponse, error) {
	info, ok := s.coreMgr.GetInfoByName(m.Name)
	if !ok {
		return &core_grpc.BaseResponse{Success: false, Message: ErrNotFound.Error()}, ErrNotFound
	}
	err := info.StartTunMode()
	if err != nil {
		return &core_grpc.BaseResponse{Success: false, Message: err.Error()}, err
	}
	return &core_grpc.BaseResponse{Success: true}, nil
}

func (s *CoreGrpcServer) ToPubKeyConnect(c context.Context, r *core_grpc.ToPubKeyConnectRequest) (*core_grpc.BaseResponse, error) {
	err := s.coreMgr.ToPubKeyConnect(r.PubKey)
	if err != nil {
		return &core_grpc.BaseResponse{Success: false, Message: err.Error()}, err
	}

	return &core_grpc.BaseResponse{Success: true}, nil
}

func (s *CoreGrpcServer) StartForwardByName(c context.Context, r *core_grpc.StartForwardRequest) (*core_grpc.BaseResponse, error) {
	info, ok := s.coreMgr.GetInfoByName(r.InfoName)
	if !ok {
		return &core_grpc.BaseResponse{Success: false, Message: ErrNotFound.Error()}, ErrNotFound
	}
	f := &JettyNat.Forward{
		Target: info,
		Name:   r.Forward.Name,
		Info: JettyNat.ForwardInfo{
			LAddr: r.Forward.LAddr,
			RAddr: r.Forward.RAddr,
			Proto: r.Forward.Proto,
		},
	}

	_, err := info.StartForward(f)
	if err != nil {
		return nil, err
	}

	return nil, nil
}

func (s *CoreGrpcServer) RelayConnect(c context.Context, r *core_grpc.RelayConnectRequest) (*core_grpc.BaseResponse, error) {
	err := s.coreMgr.RelayConnect(r.ToPubKey, r.RelayPubKey)
	if err != nil {
		return nil, err
	}

	return &core_grpc.BaseResponse{Success: true}, nil
}

func (s *CoreGrpcServer) AutoRelayConnect(c context.Context, r *core_grpc.AutoRelayRequest) (*core_grpc.BaseResponse, error) {
	err := s.coreMgr.AutoRelayConnect(r.ToPubKey)
	if err != nil {
		return nil, err
	}

	return &core_grpc.BaseResponse{Success: true}, nil
}

func (s *CoreGrpcServer) ReAutoConnect(context.Context, *core_grpc.NullRequest) (*core_grpc.BaseResponse, error) {
	s.coreMgr.AutoConnectTargets()

	return &core_grpc.BaseResponse{Success: true}, nil
}

func (s *CoreGrpcServer) BindConnectEvent(stream grpc.BidiStreamingServer[core_grpc.Decision, core_grpc.ConnEvent]) error {
	userID := fmt.Sprintf("u-%d", time.Now().UnixNano())

	sess := &JettyNat.UserSession{
		Id:      userID,
		SendCh:  make(chan *core_grpc.ConnEvent, 256),
		Pending: make(map[string]chan *core_grpc.Decision),
		Closed:  make(chan struct{}),
	}
	s.reg.Add(sess)
	defer func() {
		s.reg.Remove(userID)
		sess.FinishPending()
	}()

	recvDone := make(chan error, 1)
	go func() {
		for {
			dec, err := stream.Recv()
			if err != nil {
				recvDone <- err
				return
			}
			sess.Pmu.Lock()
			ch, ok := sess.Pending[dec.CorrId]
			sess.Pmu.Unlock()
			if ok {
				select {
				case ch <- dec: // buffered(1)，永不阻塞
				default:
				}
			}
		}
	}()

	for {
		select {
		case <-stream.Context().Done():
			return nil
		case <-recvDone:
			return nil
		case <-sess.Closed:
			return nil
		case ev := <-sess.SendCh:
			if err := stream.Send(ev); err != nil {
				return err
			}
		}
	}
}

// Decide 推送一个 ConnEvent 到某个用户端，并阻塞等待它的 Decision。
// 返回 (allow, write, err)：write 表示"放行并持久化"（身份授权=写白名单）。
// ctx 超时 / 用户端断流 / 无在线订阅者时返回错误，由队列统一转成"拒绝"。
func (s *CoreGrpcServer) Decide(ctx context.Context, connID string, remoteAddr string, meta map[string]string) (allow bool, write bool, err error) {
	sess := s.reg.Pick(connID)
	if sess == nil {
		return false, false, JettyNat.ErrNoJudge
	}

	corrID := uuid.New().String()
	ch := make(chan *core_grpc.Decision, 1)

	sess.Pmu.Lock()
	sess.Pending[corrID] = ch
	sess.Pmu.Unlock()
	defer func() {
		sess.Pmu.Lock()
		delete(sess.Pending, corrID)
		sess.Pmu.Unlock()
	}()

	ev := &core_grpc.ConnEvent{
		CorrId:     corrID,
		ConnId:     connID,
		RemoteAddr: remoteAddr,
		Meta:       meta,
	}
	select {
	case sess.SendCh <- ev: // 投递到发送通道
	case <-ctx.Done(): // 排队等不到发送机会 → 队列层面的超时
		return false, false, ctx.Err()
	case <-sess.Closed:
		return false, false, JettyNat.ErrSessionClosed
	}

	select {
	case dec := <-ch: // 用户端回传了判断
		return dec.Allow, dec.Write, nil
	case <-ctx.Done(): // 等判断超时
		return false, false, ctx.Err()
	case <-sess.Closed: // 用户端断开
		return false, false, JettyNat.ErrSessionClosed
	}
}
