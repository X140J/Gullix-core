package cmd

import (
	"context"
	pb "core/core_grpc"
	JettyNat "core/jetty_nat"
	"core/logger"
	"os"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func StartBash() {
	appCfg, err := JettyNat.LoadOrCreateConfig(JettyNat.CONFIG_PATH)
	if err != nil {
		logger.Sugar.Error("加载/创建配置文件失败:", err)
		return
	}

	// 1. 连接 gRPC 服务端
	ctx, cancel := context.WithCancel(context.Background())
	conn, err := grpc.DialContext(ctx, appCfg.Common.CoreGRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		panic(err)
	}
	client := pb.NewCoreEngineClient(conn)
	bash = new(bashMrg{
		ctx:    ctx,
		cancel: cancel,
		client: client,
	})

	select {
	case <-ctx.Done():
		logger.Sugar.Infof("Exit")
		os.Exit(0)
	}
}
