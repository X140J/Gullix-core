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
	"core/load"
	"core/logger"
	"os"
	"os/signal"
	"syscall"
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

	wg, err := load.Load(ctx, cancel)
	if err != nil {
		logger.Sugar.Errorf("核心启动失败: %v", err)
		logger.Sugar.Fatal(err)
	}

	select {
	case <-sigCh:
	case <-ctx.Done():
	}

	logger.Sugar.Infof("正在关闭...")
	cancel()
	// 通过 GetManager 读取，避免与启动流程并发读写全局变量
	if m := JettyNat.GetManager(); m != nil {
		m.CloseAllConnection()
		m.Cancel()
	}
	wg.Wait()
	os.Exit(0)
}
