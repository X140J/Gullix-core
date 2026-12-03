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
	"core/logger"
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
		// 把目标带回错误里：UI 只拿到 desc 时也能确定是哪一条连接失败、失败在哪一步。
		logger.Sugar.Warnf("gRPC 连接请求失败 目标=%s: %v", request.Target, err)
		return nil, status.Errorf(codes.Unavailable, "连接 %s 失败: %v", request.Target, err)
	}
	return &core_grpc.BaseResponse{Success: true, Message: "连接成功"}, nil
}
