/*
 * Copyright 2026 X140J
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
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
