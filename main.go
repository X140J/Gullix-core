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
	"core/version"
	"fmt"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	// 版本查询必须在初始化日志/配置之前返回：它要能在没有 config/ 的机器上运行。
	// 用法：gullix-core --version
	if version.PrintIfRequested(os.Args[1:]) {
		return
	}

	logger.InitLogger("logs/core.log", true)
	logger.Sugar.Infof("核心启动: %s", version.Full())
	err := run()
	if err != nil {
		logger.Sugar.Errorf("核心启动或运行失败: %v", err)
		_, _ = fmt.Fprintf(os.Stderr, "Gullix 核心启动或运行失败：%v\n", err)
		logger.Sync()
		pauseOnFailure()
		os.Exit(1)
	}
	logger.Sync()
}

func run() (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("核心引擎发生致命崩溃 (Panic): %v", r)
		}
		if m := JettyNat.GetManager(); m != nil {
			m.Stop()
		}
		logger.Sugar.Info("核心引擎已停止")
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	wg, err := load.Load(ctx, cancel)
	if err != nil {
		return err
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
		m.Stop()
	}
	wg.Wait()
	return nil
}
