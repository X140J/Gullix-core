package cmd

import (
	"context"
	pb "core/core_grpc"
	JettyNat "core/jetty_nat"
	"core/logger"
	"crypto/tls"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

func StartBash(ctx context.Context, wg *sync.WaitGroup, cancel context.CancelFunc) error {
	appCfg, err := JettyNat.LoadOrCreateConfig(JettyNat.CONFIG_PATH)
	if err != nil {
		logger.Sugar.Error("加载/创建配置文件失败:", err)
		return err
	}
	tlsConfig := &tls.Config{
		InsecureSkipVerify: true, // 生产环境建议导出证书并正确验证
	}
	creds := credentials.NewTLS(tlsConfig)

	conn, err := grpc.DialContext(ctx,
		appCfg.Common.CoreGRPCAddr,
		grpc.WithTransportCredentials(creds),
		grpc.WithBlock(), // 可选：阻塞直到连接成功
		grpc.WithTimeout(5*time.Second),
	)
	if err != nil {
		panic(err)
	}
	client := pb.NewCoreEngineClient(conn)

	ctxGrpc := metadata.AppendToOutgoingContext(
		context.Background(),
		"x-gullix-key", appCfg.Key.PassKey, // 与服务器 CorePassKey 完全一致
	)

	bash = new(bashMrg{
		ctx:    ctxGrpc,
		client: client,
		cancel: cancel,
	})
	err = startTui(ctx, ctxGrpc, wg, cancel, client)
	if err != nil {
		return err
	}

	return nil
}
