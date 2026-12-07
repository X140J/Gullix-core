/*
   Copyright (C) 2026  X140J

   This program is free software: you can redistribute it and/or modify
   it under the terms of the GNU Affero General Public License as published by
   the Free Software Foundation, either version 3 of the License, or
   (at your option) any later version.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU Affero General Public License for more details.

   You should have received a copy of the GNU Affero General Public License
   along with this program.  If not, see <https://www.gnu.org/licenses/>.
*/

package main

import (
	"context"
	JettyNat "core/jetty_nat"
	"core/logger"
	"core/tui"
	"core/version"
	"errors"
	"fmt"
	"os"
	"sync"
)

// todo: 加入GUI
func main() {
	if version.PrintIfRequested(os.Args[1:]) {
		return
	}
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
