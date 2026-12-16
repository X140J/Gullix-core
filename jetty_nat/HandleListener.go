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
	"net"
	"net/netip"
	"sync"

	"core/logger"

	"github.com/quic-go/quic-go"
)

const (
	maxPendingPeers      = 128
	maxPendingPeersPerIP = 16
)

type pendingPeers struct {
	mu    sync.Mutex
	total int
	byIP  map[netip.Addr]int
}

func (p *pendingPeers) acquire(ip netip.Addr) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.total >= maxPendingPeers || p.byIP[ip] >= maxPendingPeersPerIP {
		return false
	}
	p.total++
	p.byIP[ip]++
	return true
}

func (p *pendingPeers) release(ip netip.Addr) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.total--
	p.byIP[ip]--
	if p.byIP[ip] == 0 {
		delete(p.byIP, ip)
	}
}

// HandleQuicListener 带有生命周期控制的 QUIC 监听主循环
func HandleQuicListener(ctx context.Context, ls *quic.Listener) {
	logger.Sugar.Infof("Jetty 已开启监听 Addr: %s", ls.Addr().String())
	go func() {
		<-ctx.Done()
		logger.Sugar.Info("正在关闭 QUIC 监听")
		_ = ls.Close()
	}()

	pending := pendingPeers{byIP: make(map[netip.Addr]int)}
	for {
		conn, err := ls.Accept(ctx)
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

		var ip netip.Addr
		if remote, ok := conn.RemoteAddr().(*net.UDPAddr); ok {
			ip = remote.AddrPort().Addr().Unmap().WithZone("")
		}
		if !pending.acquire(ip) {
			_ = conn.CloseWithError(429, "Too many pending peer connections")
			continue
		}
		go func(c *quic.Conn) {
			defer pending.release(ip)
			remote := c.RemoteAddr().String()
			_, err := NatInfoMgr.Register(c, 0, nil)
			if err != nil {
				// register 失败时已经用 400 + 具体原因关闭了该 QUIC 连接，这里只补充远端地址后记录，
				// 不再重复 CloseWithError(500)，否则只会多出一条 "connection already closed" 噪声。
				logger.Sugar.Errorf("节点接入失败 (远端=%s): %v", remote, err)
			}
		}(conn)
	}
}
