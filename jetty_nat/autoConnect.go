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
	"crypto/ed25519"
	"encoding/hex"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"sync"

	"core/logger"
)

const autoConnPath = "./config/autoconn"

const autoConnTemplate = `# Jetty 自动连接列表
# 格式: pubkey 或 addr = noteName（备注可留空，会被忽略）
# 公钥为 64 位十六进制 Ed25519 公钥
# 地址支持 IPv4:port、[IPv6]:port 和 域名:port
# 启动时先尝试所有地址，完成后再进行公钥连接；每个目标尝试一次
# 以 # 开头的行为注释，空行忽略
#
# 示例:
# 192.0.2.1:5502 = 直连节点
# [2001:db8::1]:5502 = IPv6节点
# node.example.com:5502 = 域名节点
# 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef = NAS
`

// LoadAutoConnKeys 从 autoconn 文件读取公钥和地址列表，保留原始目标顺序。
// 只取每行的第一个字段（或 = 左边的部分），备注/空白均忽略
// 文件不存在时视为没有可选目标，不创建模板。
func LoadAutoConnKeys(filePath string) []string {
	data, err := os.ReadFile(filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		logger.Sugar.Errorf("读取 autoconn 文件失败 (%s): %v", filePath, err)
		return nil
	}

	var keys []string
	seen := make(map[string]struct{})
	for i, raw := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		// 支持 "target = note" 和 "target note" 两种写法，备注直接丢弃
		if idx := strings.Index(line, "="); idx >= 0 {
			line = strings.TrimSpace(line[:idx])
		} else if f := strings.Fields(line); len(f) > 0 {
			line = f[0]
		}

		if line == "" {
			logger.Sugar.Infof("autoconn 第 %d 行无有效目标，已忽略", i+1)
			continue
		}
		if !isAutoConnPubKey(line) {
			if err := validateAutoConnAddr(line); err != nil {
				logger.Sugar.Warnf("autoconn 第 %d 行目标 %q 无效，已忽略: %v", i+1, line, err)
				continue
			}
		}
		if _, dup := seen[line]; dup {
			continue
		}
		seen[line] = struct{}{}
		keys = append(keys, line)
	}
	return keys
}

// autoConnectTargets 分阶段连接：所有地址尝试结束后，才开始公钥探测。
// 连接函数使用管理器现有的直连/公钥连接流程，便于独立验证阶段边界。
func autoConnectTargets(ctx context.Context, targets []string, directConnect func(net.Addr) (*Info, error), pubKeyConnect func(string) error) {
	var addrs, keys []string
	seen := make(map[string]struct{})
	for _, target := range targets {
		if target == "" {
			continue
		}
		if _, ok := seen[target]; ok {
			continue
		}
		seen[target] = struct{}{}
		if isAutoConnPubKey(target) {
			keys = append(keys, target)
		} else if err := validateAutoConnAddr(target); err != nil {
			logger.Sugar.Warnf("自动连接地址 %q 无效: %v", target, err)
		} else {
			addrs = append(addrs, target)
		}
	}

	var wg sync.WaitGroup
	for _, target := range addrs {
		if ctx.Err() != nil {
			break
		}
		wg.Go(func() {
			if ctx.Err() != nil {
				return
			}
			logger.Sugar.Infof("开始自动地址连接: %s", target)
			addr, err := net.ResolveUDPAddr("udp", target)
			if err == nil && ctx.Err() == nil {
				_, err = directConnect(addr)
			}
			if err != nil {
				logger.Sugar.Warnf("自动地址连接 %s 失败: %v", target, err)
			}
		})
	}
	wg.Wait()

	for _, key := range keys {
		if ctx.Err() != nil {
			break
		}
		wg.Go(func() {
			if ctx.Err() != nil {
				return
			}
			if err := pubKeyConnect(key); err != nil {
				logger.Sugar.Warnf("自动公钥连接 %s 失败: %v", key, err)
			}
		})
	}
	wg.Wait()
	logger.Sugar.Info("已完成自动连接")
}

func isAutoConnPubKey(target string) bool {
	key, err := hex.DecodeString(target)
	return err == nil && len(key) == ed25519.PublicKeySize
}

func validateAutoConnAddr(target string) error {
	host, port, err := net.SplitHostPort(target)
	if err != nil {
		return err
	}
	if host == "" || strings.ContainsAny(host, "/\\?#@ 	\r\n") {
		return fmt.Errorf("地址主机名无效")
	}
	if strings.Contains(host, ":") {
		if _, err := netip.ParseAddr(host); err != nil {
			return err
		}
	}
	p, err := strconv.ParseUint(port, 10, 16)
	if err != nil || p == 0 {
		return fmt.Errorf("端口必须是 1 到 65535 的数字")
	}
	return nil
}
