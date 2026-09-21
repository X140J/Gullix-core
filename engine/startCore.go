package engine

import (
	"context"
	"time"

	JettyNat "core/jetty_nat"
	"core/logger"
)

var (
	// 用于控制底层 QUIC 监听协程的生命周期
	coreCtx    context.Context
	coreCancel context.CancelFunc
)

// StopCoreEngine 优雅停机：释放端口，断开所有连接
func StopCoreEngine() {
	if CoreManager == nil {
		return
	}

	logger.Sugar.Info("正在停止核心网络引擎...")
	CoreManager.Cancel()

	time.Sleep(500 * time.Millisecond)
	logger.Sugar.Info("核心网络引擎已停止。")
}

// StartCoreEngine 读取最新配置，重新拉起网络引擎
func StartCoreEngine() error {
	logger.Sugar.Info("正在启动核心网络引擎...")

	appCfg, err := JettyNat.LoadOrCreateConfig(JettyNat.CONFIG_PATH)
	if err != nil {
		return err
	}

	m, err := JettyNat.CreatManager(appCfg)
	if err != nil {
		// 绝不能把 nil 赋给 CoreManager：后续所有 handler 都会空指针崩溃
		logger.Sugar.Errorf("重启核心失败，保持当前状态: %v", err)
		return err
	}

	CoreManager = m
	return nil
}
