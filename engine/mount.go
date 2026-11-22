package engine

import (
	"context"
	"core/core_grpc"
	JettyNat "core/jetty_nat"
	"core/logger"
	"errors"
	"fmt"
	"net"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type CoreGrpcServer struct {
	coreMgr *JettyNat.NatInfoManager
	core_grpc.UnimplementedCoreEngineServer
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

	info, ok := s.coreMgr.GetByName(r.Name)
	if !ok {
		return &core_grpc.GetInfoByNameResponse{Success: false}, errors.New("未找到用户")
	}

	return &core_grpc.GetInfoByNameResponse{Success: true, Data: info.ToDTO()}, nil
}
func (s *CoreGrpcServer) GetInfoConnections(c context.Context, r *core_grpc.GetInfoByNameRequest) (*core_grpc.GetInfoConnectionsResponse, error) {
	if s.coreMgr == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	info, ok := s.coreMgr.GetByName(r.Name)
	if !ok {
		return nil, errors.New("未找到用户")
	}
	list := info.GetConnectionsList()

	return &core_grpc.GetInfoConnectionsResponse{Success: true, List: list}, nil
}
func (s *CoreGrpcServer) GetInfoForwards(c context.Context, r *core_grpc.GetInfoByNameRequest) (*core_grpc.GetInfoForwardsResponse, error) {
	if s.coreMgr == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	info, ok := s.coreMgr.GetByName(r.Name)
	if !ok {
		return nil, errors.New("未找到用户")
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

	info, ok := s.coreMgr.GetByName(r.Name)
	if !ok {
		return nil, errors.New("未找到用户")
	}

	list := info.GetOnForwardServer()

	return &core_grpc.GetInfoOnForwardsResponse{Success: true, List: list}, nil
}

func (s *CoreGrpcServer) GetInfoNetStatus(c context.Context, r *core_grpc.GetInfoByPubKeyRequest) (*core_grpc.NetStatusRespown, error) {
	info, ok := s.coreMgr.GetInfoByPubKey(r.PubKey)
	if !ok {
		return nil, errors.New("未找到用户")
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

	info, ok := s.coreMgr.GetByName(r.InfoName)
	if !ok {
		return nil, errors.New("未找到用户")
	}

	err := info.StopForwardByID(r.UUID)
	if err != nil {
		return nil, err
	}
	return &core_grpc.BaseResponse{Success: true}, nil
}
func (s *CoreGrpcServer) DeleteForward(c context.Context, r *core_grpc.DeleteForwardServerRequest) (*core_grpc.BaseResponse, error) {
	if s.coreMgr == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	err := s.coreMgr.DeleteForwardServerByName(r.ForwardName...)
	if err != nil {
		return nil, err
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
		s.coreMgr.Cancel()
	}()

	return &core_grpc.BaseResponse{Success: true}, nil
}

func (s *CoreGrpcServer) DirectConnect(c context.Context, r *core_grpc.DirectConnectRequest) (*core_grpc.BaseResponse, error) {
	addr, err := net.ResolveUDPAddr("udp", r.Addr)
	if err != nil {
		return &core_grpc.BaseResponse{Success: false, Message: fmt.Sprintf("Error:%v", err)}, err
	}

	_, err = s.coreMgr.DirectConnect(addr)
	if err != nil {
		return &core_grpc.BaseResponse{Success: false, Message: fmt.Sprintf("Error:%v", err)}, err
	}

	return &core_grpc.BaseResponse{Success: true}, err
}
func (s *CoreGrpcServer) JettyConnect(c context.Context, r *core_grpc.JettyConnectRequest) (*core_grpc.BaseResponse, error) {
	info, ok := s.coreMgr.GetByName(r.From)
	if !ok {
		return &core_grpc.BaseResponse{Success: false}, errors.New("未找到接应对象")
	}
	err := info.JettyConnect(r.Target)
	if err != nil {
		return &core_grpc.BaseResponse{Success: false}, err
	}
	return &core_grpc.BaseResponse{Success: true}, nil
}
func (s *CoreGrpcServer) DisconnectInfoByName(c context.Context, r *core_grpc.GetInfoByNameRequest) (*core_grpc.BaseResponse, error) {
	info, ok := s.coreMgr.GetByName(r.Name)
	if !ok {
		return &core_grpc.BaseResponse{Success: false}, errors.New("未知用户")
	}
	err := info.Close()
	if err != nil {
		return &core_grpc.BaseResponse{Success: false}, err
	}
	return &core_grpc.BaseResponse{Success: true}, nil
}

func (s *CoreGrpcServer) RemoveInfoByName(c context.Context, r *core_grpc.GetInfoByNameRequest) (*core_grpc.BaseResponse, error) {
	info, ok := s.coreMgr.GetByName(r.Name)
	if !ok {
		return &core_grpc.BaseResponse{Success: false}, errors.New("未知用户")
	}
	err := info.Remove()
	if err != nil {
		return nil, err
	}
	return &core_grpc.BaseResponse{Success: true}, nil
}

func (s *CoreGrpcServer) ReconnectInfoByName(c context.Context, r *core_grpc.GetInfoByNameRequest) (*core_grpc.BaseResponse, error) {
	info, ok := s.coreMgr.GetByName(r.Name)
	if !ok {
		return &core_grpc.BaseResponse{Success: false}, errors.New("未知用户")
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

func (s *CoreGrpcServer) StartTunMode(ctx context.Context, m *core_grpc.GetInfoByNameRequest) (*core_grpc.BaseResponse, error) {
	info, ok := s.coreMgr.GetByName(m.Name)
	if !ok {
		return &core_grpc.BaseResponse{Success: false, Message: "未知目标"}, errors.New("未知目标")
	}
	logger.Sugar.Infof("将与%s开启TUN模式", info.Name)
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
	info, ok := s.coreMgr.GetByName(r.InfoName)
	if !ok {
		return nil, errors.New("未知目标")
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
