package main

import (
	"context"
	"core/auth"
	"core/cmd"
	"core/engine"
	JettyNat "core/jetty_nat"
	"core/logger"
)

func Load(ctx context.Context) (err error) {
	appCfg, err := JettyNat.LoadOrCreateConfig(JettyNat.CONFIG_PATH)
	if err != nil {
		logger.Sugar.Error("加载/创建配置文件失败:", err)
		return err
	}

	if appCfg.Key.PublicKey == "" || appCfg.Key.PrivateKey == "" {
		pubKey, privKey, err := auth.GenerateKeyPair()
		if err != nil {
			return err
		}
		appCfg.Key.PublicKey = pubKey
		appCfg.Key.PrivateKey = privKey
		if err := appCfg.SaveConfig(JettyNat.CONFIG_PATH); err != nil {
			logger.Sugar.Error("保存密钥到配置文件失败:", err)
			return err
		}
	}

	// 本地 IPC 通信密钥不能为空：为空等同于把核心接口对本机所有进程敞开
	if appCfg.Key.PassKey == "" {
		passKey, err := auth.GeneratePassKey()
		if err != nil {
			logger.Sugar.Error("生成通信密钥失败:", err)
			return err
		}
		appCfg.Key.PassKey = passKey
		if err := appCfg.SaveConfig(JettyNat.CONFIG_PATH); err != nil {
			logger.Sugar.Error("保存通信密钥到配置文件失败:", err)
			return err
		}
		logger.Sugar.Infof("已自动生成本地通信密钥并写入 %s", JettyNat.CONFIG_PATH)
	}

	engine.SetPassKey(appCfg.Key.PassKey)

	m, err := JettyNat.CreatManager(appCfg)
	if err != nil {
		logger.Sugar.Error("创建核心管理器失败:", err)
		return err
	}

	engine.InitEngine(m)
	go func() {
		err := engine.StartGRPCServer(ctx, appCfg.Common.CoreGRPCAddr)
		if err != nil {
			logger.Sugar.Warnf("开启GRPC服务失败: %s", err)
		}

	}()
	go func() {
		err = engine.StartAPIServer(ctx, appCfg.Common.DaemonAddr)
		if err != nil {
			logger.Sugar.Warnf("开启API服务失败: %s", err)
		}
	}()
	go func() {
		err = cmd.StartBash(ctx)
		if err != nil {
			logger.Sugar.Warnf("开启Tui服务失败: %s", err)
		}
	}()

	return err
}
