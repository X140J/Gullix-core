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

package JettyNat

import (
	"context"

	"core/logger"

	"github.com/quic-go/quic-go"
)

// HandleQuicListener 带有生命周期控制的 QUIC 监听主循环
func HandleQuicListener(ctx context.Context, ls *quic.Listener) {
	logger.Sugar.Infof("Jetty 已开启监听 Addr: %s", ls.Addr().String())
	go func() {
		<-ctx.Done()
		logger.Sugar.Info("收到核心停机信号，正在关闭底层的 QUIC 监听门卫...")
		_ = ls.Close()
	}()

	for {
		conn, err := ls.Accept(context.Background())
		if err != nil {
			select {
			case <-ctx.Done():
				logger.Sugar.Info("QUIC 监听循环已退出")
				return
			default:
				logger.Sugar.Errorf("Accept 异常退出: %v", err)
				return
			}
		}

		go func(c *quic.Conn) {
			_, err := NatInfoMgr.Register(c, 0, nil)
			if err != nil {
				logger.Sugar.Errorf("节点接入失败: %v", err)
				err := c.CloseWithError(500, "Registration Failed")
				if err != nil {
					logger.Sugar.Warnf("CloseErr: %s", err)
				}
			}
		}(conn)
	}
}
