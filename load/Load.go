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

	return &wg, nil
}
