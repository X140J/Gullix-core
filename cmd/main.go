package main

import (
	"context"
	"core/logger"
	"core/tui"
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
		return
	}
}
