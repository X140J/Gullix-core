package engine

import (
	"context"
	"crypto/subtle"
	"errors"
	"net"
	"sync"

	"core/core_grpc"
	"core/logger"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// AuthInterceptor gRPC 鉴权拦截器
func AuthInterceptor(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
	// 服务端未配置密钥时必须拒绝：否则「空 == 空」会让任何本机进程都能调用核心接口
	if CorePassKey == "" {
		logger.Sugar.Error("gRPC 拒绝调用：核心未配置通信密钥 (PassKey)")
		return nil, status.Errorf(codes.FailedPrecondition, "核心未配置通信密钥")
	}

	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, status.Errorf(codes.Unauthenticated, "请求中缺失 Metadata")
	}

	keys := md.Get("x-gullix-key")
	if len(keys) == 0 || keys[0] == "" {
		return nil, status.Errorf(codes.Unauthenticated, "请求中缺失认证密钥")
	}
	clientKey := keys[0]

	if len(clientKey) != len(CorePassKey) || subtle.ConstantTimeCompare([]byte(clientKey), []byte(CorePassKey)) != 1 {
		logger.Sugar.Warnf("gRPC API 拦截: 密钥验证失败 (方法: %s)", info.FullMethod)
		return nil, status.Errorf(codes.Unauthenticated, "非法的调用凭证")
	}

	return handler(ctx, req)
}

// StartGRPCServer 启动核心引擎的常驻 gRPC 监听循环
func StartGRPCServer(ctx context.Context, wg *sync.WaitGroup, addr string) error {
	if CorePassKey == "" {
		err := errors.New("核心通信密钥为空，拒绝启动 gRPC 服务（请在 config/core.ini 配置 PassKey）")
		logger.Sugar.Error(err)
		return err
	}

	cert, err := generateMemoryTLSCert()
	if err != nil {
		logger.Sugar.Errorf("生成本地安全证书失败: %v", err)
		return err
	}

	creds := credentials.NewServerTLSFromCert(&cert)

	lis, err := net.Listen("tcp", addr)
	if err != nil {
		logger.Sugar.Errorf("监听地址失败 %s: %v", addr, err)
		return err
	}

	grpcServer := grpc.NewServer(
		grpc.Creds(creds),
		grpc.ChainUnaryInterceptor(
			RecoveryInterceptor,
			AuthInterceptor,
		),
	)

	core_grpc.RegisterCoreEngineServer(grpcServer, &CoreGrpcServer{})

	logger.Sugar.Infof("核心 gRPC 监听引擎已启动 (安全模式)，正在监听: %s", addr)
	wg.Go(func() {
		<-ctx.Done()
		grpcServer.GracefulStop()
		logger.Sugar.Infof("核心 gRPC 监听引擎已退出，Addr: %s", addr)
	})

	if err := grpcServer.Serve(lis); err != nil {
		logger.Sugar.Errorf("gRPC 服务器异常退出: %v", err)
		return err
	}
	return nil
}

// RecoveryInterceptor 全局崩溃恢复拦截器
func RecoveryInterceptor(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp interface{}, err error) {
	defer func() {
		if r := recover(); r != nil {
			logger.Sugar.Errorf("gRPC 致命崩溃被拦截 [%s]: %v", info.FullMethod, r)
			// 将崩溃转化为一个优雅的 gRPC 内部错误返回给前端，而不是直接断开 TCP 连接
			err = status.Errorf(codes.Internal, "核心引擎内部处理崩溃: %v", r)
		}
	}()
	return handler(ctx, req)
}
