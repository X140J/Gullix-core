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
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
)

// connectTarget 分派已验证的连接目标，公钥发现失败时尝试自动中继。
func connectTarget(ctx context.Context, target string, direct func(context.Context, net.Addr) error, discover, relay func(context.Context, string) error) error {
	if ctx == nil {
		return errors.New("连接 context 不能为空")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if target == "" || strings.TrimSpace(target) != target {
		return errors.New("请输入地址或 64 位十六进制公钥")
	}
	if isAutoConnPubKey(target) {
		err := discover(ctx, target)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if relayErr := relay(ctx, target); relayErr != nil {
			return fmt.Errorf("公钥连接与自动中继均失败: %w", errors.Join(err, relayErr))
		}
		return nil
	}
	if err := validateAutoConnAddr(target); err != nil {
		return fmt.Errorf("目标必须是 host:port、[IPv6]:port 或 64 位十六进制公钥: %w", err)
	}
	host, port, _ := net.SplitHostPort(target)
	var ip net.IP
	zone := ""
	if idx := strings.LastIndex(host, "%"); idx >= 0 {
		zone = host[idx+1:]
		host = host[:idx]
	}
	ip = net.ParseIP(host)
	if ip == nil {
		addrs, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return fmt.Errorf("解析地址失败: %w", err)
		}
		if len(addrs) == 0 {
			return errors.New("域名未返回地址")
		}
		ip, zone = addrs[0].IP, addrs[0].Zone
	}
	number, _ := strconv.Atoi(port)
	return direct(ctx, &net.UDPAddr{IP: ip, Port: number, Zone: zone})
}

// Connect 是交互式连接的统一入口。地址直连；公钥先发现直连，失败后自动选中继。
// 成功的节点使用管理器生命周期，不随本次请求结束而断开。
func (m *NatInfoManager) Connect(ctx context.Context, target string) error {
	if m == nil || m.ctx == nil || m.Config == nil {
		return errors.New("连接管理器未初始化")
	}
	if ctx == nil {
		return errors.New("连接 context 不能为空")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(m.ctx, cancel)
	defer stop()
	if m.ctx.Err() != nil {
		return m.ctx.Err()
	}
	if isAutoConnPubKey(target) {
		if target == m.Config.Key.PublicKey {
			return errors.New("不能连接自己")
		}
		if peer, ok := m.GetInfoByPubKey(target); ok && peer != nil && peer.GetStatus() == Online {
			return nil
		}
	}
	return connectTarget(ctx, target, func(ctx context.Context, addr net.Addr) error {
		_, err := m.dialAndRegister(ctx, addr, "", nil)
		return err
	}, m.toPubKeyConnect, func(ctx context.Context, key string) error {
		return m.autoRelayConnect(ctx, key, probeRelay, m.connectAutoRelay)
	})
}
