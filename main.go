package main

import (
	"context"
	JettyNat "core/jetty_nat"
	"core/logger"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	logger.InitLogger("logs/core.log", true)

	defer func() {
		if r := recover(); r != nil {
			logger.Sugar.Errorf("核心引擎发生致命崩溃 (Panic): %v", r)
		}
		// 管理器可能尚未创建（例如配置加载失败），必须先判空再使用，
		// 否则这里会二次 panic 掩盖真正的启动错误
		if m := JettyNat.GetManager(); m != nil {
			m.Cancel()
		}
		logger.Sugar.Info("核心引擎已停止")
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	ctx, cancel := context.WithCancel(context.Background())

	if err := Load(ctx); err != nil {
		logger.Sugar.Errorf("核心启动失败: %v", err)
		logger.Sugar.Fatal(err)
	}

	select {
	case <-sigCh:
		logger.Sugar.Infof("正在关闭...")
		cancel()
		// 通过 GetManager 读取，避免与启动流程并发读写全局变量
		if m := JettyNat.GetManager(); m != nil {
			m.CloseAllConnection()
			m.Cancel()
		}
		// 给关闭流程一点时间完成
		time.Sleep(500 * time.Millisecond)
		os.Exit(0)

	}
}
