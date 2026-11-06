package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"time"

	"core/core_grpc"
	JettyNat "core/jetty_nat"
	"core/logger"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// mountCoreHandlers 集中挂载所有与 NatInfoManager 相关的操作
func mountCoreHandlers() {
	// 状态查询类
	Register("GetAllConnections", func(payload []byte) Response {
		list := CoreManager.GetAllConnectionsOrderByName()
		var listTDO []*core_grpc.InfoDTO
		for _, v := range list {
			listTDO = append(listTDO, v.ToDTO())
		}
		return Response{Success: true, Data: map[string]any{
			"list":  listTDO,
			"total": len(listTDO),
		}}
	})
	Register("GetMyForwardServers", func(payload []byte) Response {
		list := CoreManager.GetMyForwardServers()
		var listTDO []JettyNat.ForwardServer
		for _, v := range list {
			listTDO = append(listTDO, *v)
		}

		return Response{Success: true, Data: map[string]any{
			"list":  listTDO,
			"total": len(listTDO),
		}}
	})
	Register("GetOnForwardServers", func(payload []byte) Response {
		list := CoreManager.GetAllOnForWardServers()
		var listDTO []*core_grpc.ForwardDTO
		for _, v := range list {
			listDTO = append(listDTO, v.ToDTO())
		}

		return Response{
			Success: true,
			Data: map[string]any{
				"list": listDTO,
			},
		}
	})
	Register("GetInfoByName", func(payload []byte) Response {
		var args struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(payload, &args); err != nil {
			return Response{Success: false, Message: "参数解析失败"}
		}

		info, ok := CoreManager.GetByName(args.Name)
		if !ok {
			return Response{
				Success: false,
				Message: "unknown target",
			}
		}
		return Response{
			Success: true,
			Data: map[string]any{
				"info": info.ToDTO(),
			},
		}
	})
	Register("GetInfoConnections", func(payload []byte) Response {
		var args struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(payload, &args); err != nil {
			return Response{Success: false, Message: "参数解析失败"}
		}
		info, ok := CoreManager.GetByName(args.Name)
		if !ok {
			return Response{Success: false, Message: "用户不存在"}
		}
		list := info.GetConnectionsList()
		return Response{
			Success: true,
			Data: map[string]any{
				"list": list,
			},
		}
	})
	Register("GetInfoForwards", func(payload []byte) Response {
		var args struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(payload, &args); err != nil {
			return Response{Success: false, Message: "参数解析失败"}
		}
		info, ok := CoreManager.GetByName(args.Name)
		if !ok {
			return Response{Success: false, Message: "用户不存在"}
		}
		list, err := info.GetForwardServers()
		if err != nil {
			return Response{Success: false, Message: err.Error()}
		}
		var listTDO []JettyNat.ForwardServer
		for _, v := range list {
			listTDO = append(listTDO, *v)
		}
		return Response{
			Success: true,
			Data: map[string]any{
				"list": listTDO,
			},
		}
	})
	Register("GetInfoOnForwards", func(payload []byte) Response {
		var args struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(payload, &args); err != nil {
			return Response{Success: false, Message: "参数解析失败"}
		}
		info, ok := CoreManager.GetByName(args.Name)
		if !ok {
			return Response{Success: false, Message: "用户不存在"}
		}
		list := info.GetOnForwardServer()
		return Response{Success: true, Data: map[string]any{
			"list":  list,
			"total": len(list),
		}}
	})
	Register("GetSystemStats", func(payload []byte) Response {
		connCount := len(CoreManager.GetAllConnections())
		forwardCount := len(CoreManager.GetAllOnForWardServers())

		stats := map[string]int{
			"connectNum": connCount,
			"forwardNum": forwardCount,
		}
		return Response{Success: true, Data: stats}
	})
	Register("GetCoreConfig", func(payload []byte) Response {
		cfg := CoreManager.GetConfig().DTO()
		return Response{
			Success: true,
			Data:    cfg,
		}
	})
	// 操作控制类
	Register("SetNewForward", func(payload []byte) Response {
		var args struct {
			IP     string   `json:"ip"`
			Proto  string   `json:"proto"`
			Notice string   `json:"notice"`
			Ports  []string `json:"ports"`
		}
		if err := json.Unmarshal(payload, &args); err != nil {
			return Response{Success: false, Message: "参数解析失败"}
		}
		if err := CoreManager.SetNewForward(args.IP, args.Proto, args.Notice, args.Ports...); err != nil {
			return Response{Success: false, Message: err.Error()}
		}
		return Response{Success: true, Message: "转发注册成功"}
	})
	Register("StopOnForwardServer", func(payload []byte) Response {
		var args struct {
			TargetName string `json:"target_name"`
			Name       string `json:"name"`
		}
		if err := json.Unmarshal(payload, &args); err != nil {
			return Response{Success: false, Message: "参数解析失败"}
		}
		info, ok := CoreManager.GetByName(args.TargetName)
		if !ok {
			return Response{Success: false, Message: "对象不存在"}
		}
		f, ok := info.GetForward(args.Name)
		if !ok {
			return Response{Success: false, Message: "转发服务不存在"}
		}
		f.Stop()
		return Response{Success: true, Message: "转发已停止"}
	})
	Register("DeleteForward", func(payload []byte) Response {
		var args struct {
			Name []string `json:"name"`
		}
		if err := json.Unmarshal(payload, &args); err != nil {
			return Response{Success: false, Message: "参数错误"}
		}
		err := CoreManager.DeleteForwardServerByName(args.Name...)
		if err != nil {
			return Response{Success: false, Message: "出现错误：" + err.Error()}
		}
		return Response{Success: true, Message: "删除成功"}
	})
	Register("DirectConnect", func(payload []byte) Response {
		var args struct {
			Addr string `json:"addr"`
		}
		if err := json.Unmarshal(payload, &args); err != nil {
			return Response{Success: false, Message: "参数错误"}
		}

		addr, err := net.ResolveUDPAddr("udp", args.Addr)
		if err != nil {
			return Response{Success: false, Message: fmt.Sprintf("Error:%v", err)}
		}

		err = CoreManager.DirectConnect(addr)
		if err != nil {
			return Response{Success: false, Message: fmt.Sprintf("Error:%v", err)}
		}

		return Response{
			Success: true,
			Message: "连接成功",
		}
	})
	Register("JettyConnect", func(payload []byte) Response {
		var args struct {
			From string `json:"from"`
			To   string `json:"to"`
		}
		if err := json.Unmarshal(payload, &args); err != nil {
			return Response{Success: false, Message: "参数错误"}
		}

		err := CoreManager.JettyConnect(args.From, args.To)
		if err != nil {
			return Response{Success: false, Message: err.Error()}
		}
		return Response{
			Success: true,
		}
	})
	Register("CloseConnectionByName", func(payload []byte) Response {
		var args struct {
			Name string `json:"name"`
		}
		err := json.Unmarshal(payload, &args)
		if err != nil {
			return Response{Success: false, Message: err.Error()}
		}
		CoreManager.CloseByName(args.Name)
		return Response{Success: true, Message: "连接已断开"}
	})
	Register("ReconnectByName", func(payload []byte) Response {
		var args struct {
			Name string `json:"name"`
		}
		err := json.Unmarshal(payload, &args)
		if err != nil {
			return Response{Success: false, Message: err.Error()}
		}
		info, ok := CoreManager.GetByName(args.Name)
		if !ok {
			return Response{Success: false, Message: "未找到对象"}
		}
		err = info.Reconnect()
		if err != nil {
			return Response{Success: false, Message: err.Error()}
		}
		return Response{Success: true, Message: "已重新连接"}
	})
	Register("RemoveByName", func(payload []byte) Response {
		var args struct {
			Name string `json:"name"`
		}
		err := json.Unmarshal(payload, &args)
		if err != nil {
			return Response{Success: false, Message: err.Error()}
		}
		info, ok := CoreManager.GetByName(args.Name)
		if !ok {
			return Response{Success: false, Message: "未找到目标"}
		}
		info.Remove()
		return Response{Success: true}
	})

	//config类
	Register("FlushConfig", func(payload []byte) Response {
		err := CoreManager.FlushConfig()
		if err != nil {
			return Response{Success: false, Message: err.Error()}
		}
		return Response{Success: true}
	})
	//Register("UpdateConfig", func(payload []byte) EngineResponse {
	//	var currentDTO *core_grpc.AppConfigDTO
	//	currentDTO = CoreManager.GetConfig().DTO()
	//	err := json.Unmarshal(payload, &currentDTO)
	//	if err != nil {
	//		return EngineResponse{Success: false, Message: "参数格式错误"}
	//	}
	//	err = CoreManager.UpdateConfig(currentDTO)
	//	if err != nil {
	//		return EngineResponse{Success: false, Message: "磁盘保存失败: " + err.Error()}
	//	}
	//
	//	return EngineResponse{Success: true, Message: "配置已完成局部更新并应用"}
	//})

	//停止核心
	Register("RestartEngine", func(payload []byte) Response {
		// 这里执行你原本封装在 core 里的重启逻辑
		// 注意不要在 HTTP 协程里直接 os.Exit()
		go func() {
			// 给 HTTP 响应留一点时间发出去，然后再停掉服务
			time.Sleep(500 * time.Millisecond)
			StopCoreEngine()
			err := StartCoreEngine()
			if err != nil {
				logger.Sugar.Error(err)
				return
			}
		}()
		return Response{Success: true, Message: "核心即将重启"}
	})
	Register("CloseCore", func(payload []byte) Response {
		go func() {
			logger.Sugar.Info("Core Stopped, 正在清理底层资源...")
			JettyNat.NatInfoMgr.CloseAllConnection()
			time.Sleep(1 * time.Second)
			if err := logger.Sugar.Sync(); err != nil {
			}
			os.Exit(0)
		}()
		return Response{Success: true, Message: "一秒后核心将关闭"}
	})
}

type CoreGrpcServer struct {
	coreMgr *JettyNat.NatInfoManager
	core_grpc.UnimplementedCoreEngineServer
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
func (*CoreGrpcServer) GetOnForwardServers(context.Context, *core_grpc.GetOnForwardServersRequest) (*core_grpc.GetOnForwardServersResponse, error) {
	list := CoreManager.GetAllOnForWardServers()
	var listDTO []*core_grpc.ForwardDTO
	for _, v := range list {
		listDTO = append(listDTO, v.ToDTO())
	}

	return &core_grpc.GetOnForwardServersResponse{List: listDTO, Total: int32(len(list))}, nil
}
func (*CoreGrpcServer) GetCoreConfig(context.Context, *core_grpc.GetCoreConfigRequest) (*core_grpc.GetCoreConfigResponse, error) {
	if CoreManager == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	cfg := CoreManager.GetConfig()
	return &core_grpc.GetCoreConfigResponse{Success: true, Data: cfg.DTO()}, nil
}
func (*CoreGrpcServer) GetInfoByName(c context.Context, r *core_grpc.GetInfoByNameRequest) (*core_grpc.GetInfoByNameResponse, error) {
	if CoreManager == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	info, ok := CoreManager.GetByName(r.Name)
	if !ok {
		return &core_grpc.GetInfoByNameResponse{Success: false}, errors.New("未找到用户")
	}

	return &core_grpc.GetInfoByNameResponse{Success: true, Data: info.ToDTO()}, nil
}
func (*CoreGrpcServer) GetInfoConnections(c context.Context, r *core_grpc.GetInfoByNameRequest) (*core_grpc.GetInfoConnectionsResponse, error) {
	if CoreManager == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	info, ok := CoreManager.GetByName(r.Name)
	if !ok {
		return nil, errors.New("未找到用户")
	}
	list := info.GetConnectionsList()

	return &core_grpc.GetInfoConnectionsResponse{Success: true, List: list}, nil
}
func (*CoreGrpcServer) GetInfoForwards(c context.Context, r *core_grpc.GetInfoByNameRequest) (*core_grpc.GetInfoForwardsResponse, error) {
	if CoreManager == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	info, ok := CoreManager.GetByName(r.Name)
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
func (*CoreGrpcServer) GetInfoOnForwards(c context.Context, r *core_grpc.GetInfoByNameRequest) (*core_grpc.GetInfoOnForwardsResponse, error) {
	if CoreManager == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	info, ok := CoreManager.GetByName(r.Name)
	if !ok {
		return nil, errors.New("未找到用户")
	}

	list := info.GetOnForwardServer()

	return &core_grpc.GetInfoOnForwardsResponse{Success: true, List: list}, nil
}

func (*CoreGrpcServer) SetNewForward(c context.Context, r *core_grpc.SetNewForwardRequest) (*core_grpc.BaseResponse, error) {
	if CoreManager == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	err := CoreManager.SetNewForward(r.IP, r.Proto, r.Notice, r.Ports...)
	if err != nil {
		return &core_grpc.BaseResponse{Success: false, Message: err.Error()}, err
	}
	return &core_grpc.BaseResponse{Success: true}, nil
}

func (*CoreGrpcServer) StopOnForwardServer(c context.Context, r *core_grpc.StopOnForwardServerRequest) (*core_grpc.BaseResponse, error) {
	if CoreManager == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	info, ok := CoreManager.GetByName(r.InfoName)
	if !ok {
		return nil, errors.New("未找到用户")
	}

	err := info.StopOnForwardServerByName(r.ForwardName)
	if err != nil {
		return nil, err
	}
	return &core_grpc.BaseResponse{Success: true}, nil
}
func (*CoreGrpcServer) DeleteForward(c context.Context, r *core_grpc.DeleteForwardServerRequest) (*core_grpc.BaseResponse, error) {
	if CoreManager == nil {
		return nil, status.Errorf(codes.Unavailable, "核心管理器尚未就绪，请稍候...")
	}

	err := CoreManager.DeleteForwardServerByName(r.ForwardName...)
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
		CoreManager.Cancel()
	}()

	return &core_grpc.BaseResponse{Success: true}, nil
}

func (s *CoreGrpcServer) DirectConnect(c context.Context, r *core_grpc.DirectConnectRequest) (*core_grpc.BaseResponse, error) {
	addr, err := net.ResolveUDPAddr("udp", r.Addr)
	if err != nil {
		return &core_grpc.BaseResponse{Success: false, Message: fmt.Sprintf("Error:%v", err)}, err
	}

	err = s.coreMgr.DirectConnect(addr)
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

func (*CoreGrpcServer) GetViewInfo(context.Context, *core_grpc.NullRequest) (*core_grpc.GetViewInfoResponse, error) {
	return &core_grpc.GetViewInfoResponse{
		OnForwardNum:  int32(len(CoreManager.GetAllOnForWardServers())),
		ConnectionNum: int32(len(CoreManager.GetAllConnections())),
	}, nil
}

func (s *CoreGrpcServer) StartTunMode(ctx context.Context, m *core_grpc.GetInfoByNameRequest) (*core_grpc.BaseResponse, error) {
	info, ok := CoreManager.GetByName(m.Name)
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

	err := info.StartForward(f)
	if err != nil {
		return nil, err
	}

	return nil, nil
}
