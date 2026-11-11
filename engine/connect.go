package engine

import (
	"context"
	"core/core_grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *CoreGrpcServer) Connect(ctx context.Context, request *core_grpc.ConnectRequest) (*core_grpc.BaseResponse, error) {
	if s.coreMgr == nil {
		return nil, status.Error(codes.Unavailable, "核心管理器尚未就绪")
	}
	if request == nil {
		return nil, status.Error(codes.InvalidArgument, "连接目标不能为空")
	}
	if err := s.coreMgr.Connect(ctx, request.Target); err != nil {
		return nil, err
	}
	return &core_grpc.BaseResponse{Success: true, Message: "连接成功"}, nil
}
