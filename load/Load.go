package load

import (
	"context"
	"core/engine"
	JettyNat "core/jetty_nat"
	"core/logger"
	"fmt"
	"sync"
)

func Load(ctx context.Context, cancel context.CancelFunc) (wge *sync.WaitGroup, err error) {
	appCfg, err := JettyNat.LoadConfig(JettyNat.ConfigPath)
	if err != nil {
		logger.Sugar.Error("加载配置文件失败:", err)
		return nil, err
	}

	m, err := JettyNat.CreatManager(appCfg)
	if err != nil {
		return nil, fmt.Errorf("网络引擎启动失败: %w", err)
	}

	var wg sync.WaitGroup
	engine.SetPassKey(appCfg.Key.PassKey)
	if err := engine.StartGRPCServer(ctx, &wg, m, appCfg.Common.CoreGRPCAddr); err != nil {
		m.Cancel()
		if m.QUICTransport != nil {
			_ = m.QUICTransport.Close()
		}
		JettyNat.SetManager(nil)
		return nil, fmt.Errorf("核心控制接口启动失败: %w", err)
	}
	engine.InitEngine(m)

	return &wg, nil
}
