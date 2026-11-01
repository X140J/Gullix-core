package main

import (
	"context"
	"core/logger"
	"core/tui"
	"fmt"
	"os"
	"sync"
)

// todo: 加入GUI
func main() {
	logger.InitLogger("logs/tui.log", false)
	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	err := tui.StartBash(ctx, &wg, cancel)
	if err != nil {
		logger.Sugar.Warnf("开启tui失败 %s", err)
		_, _ = fmt.Fprintf(os.Stderr, "Gullix TUI 启动失败：%s\n请确认核心服务已启动，并检查配置中的 CoreGRPCAddr。\n", err)
		return
	}
}
