package main

import (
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
		// 确保无论如何都会触发取消，释放所有资源
		JettyNat.NatInfoMgr.Cancel()
		logger.Sugar.Info("核心引擎已停止")
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		logger.Sugar.Infof("正在关闭...")
		JettyNat.NatInfoMgr.CloseAllConnection()
		JettyNat.NatInfoMgr.Cancel()
		// 给关闭流程一点时间完成
		time.Sleep(500 * time.Millisecond)
		os.Exit(0)
	}()

	err := Load()
	if err != nil {
		logger.Sugar.Fatal(err)
	}
}
