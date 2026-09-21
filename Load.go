package main

import (
	"core/auth"
	"core/engine"
	JettyNat "core/jetty_nat"
	"core/logger"
)

func Load() (err error) {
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

	m, err := JettyNat.CreatManager(appCfg)
	if err != nil {
		logger.Sugar.Error("创建核心管理器失败:", err)
		return err
	}

	engine.InitEngine(m)
	go engine.StartGRPCServer(appCfg.Common.CoreGRPCAddr, appCfg.Key.PassKey)
	err = engine.StartAPIServer(appCfg.Common.DaemonAddr, appCfg.Key.PassKey)

	return err
}
