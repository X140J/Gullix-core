package main

import (
	"context"
	JettyNat "core/jetty_nat"
	"core/logger"
	"core/tui"
	"errors"
	"fmt"
	"os"
	"sync"
)

// todo: 加入GUI
func main() {
	logger.InitLogger("logs/tui.log", false)
	defer logger.Sync()
	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := tui.StartBash(ctx, &wg, cancel)
	if err != nil {
		logger.Sugar.Warnf("开启tui失败 %s", err)
		_, _ = fmt.Fprintf(os.Stderr, "Gullix TUI 启动失败：%s\n", err)
		var cfgErr *JettyNat.ConfigError
		if !errors.As(err, &cfgErr) {
			_, _ = fmt.Fprintln(os.Stderr, "请确认核心服务已启动，并检查配置中的 CoreGRPCAddr。")
		}
		cancel()
		logger.Sync()
		os.Exit(1)
	}
}
