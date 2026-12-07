//go:build darwin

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

package tun

import (
	"context"
	"core/logger"
	"fmt"
	"net"
	"os/exec"
	"strconv"
	"strings"

	"github.com/songgao/water"
)

// OpenTun macOS 版本（基于系统 utun 点对点接口）。
//
// 说明：
//   - macOS 只允许 utun[0-9]+ 的接口名，且无法可靠地按自定义名字创建，
//     因此这里仅在 name 本身就是 utunN 时使用它，否则交给内核自动分配，
//     真正的接口名以返回的 Device.Name() 为准。
//   - utun 是点对点接口，ifconfig 必须显式给出"目的地址"；这里沿用 WireGuard
//     的做法：本端与对端都填同一个 virtualIP，用 /前缀 设置掩码。
func OpenTun(ctx context.Context, name string, virtualIP string, cidr string) (Device, error) {
	prefix, err := prefixLenFromCIDR(cidr)
	if err != nil {
		return nil, fmt.Errorf("解析 CIDR 失败: %w", err)
	}

	config := water.Config{DeviceType: water.TUN}
	if strings.HasPrefix(name, "utun") {
		// 调用方明确给了 utunN，就尝试按它创建；否则内核分配下一个空闲号。
		config.Name = name
	}

	ifce, err := water.New(config)
	if err != nil {
		return nil, fmt.Errorf("创建 TUN 设备失败: %w", err)
	}
	realName := ifce.Name()

	// 配置点对点地址并启用网卡
	addrCmd := exec.Command("ifconfig", realName, "inet",
		virtualIP+"/"+strconv.Itoa(prefix), virtualIP, "up")
	if out, err := addrCmd.CombinedOutput(); err != nil {
		ifce.Close()
		return nil, fmt.Errorf("配置 IP 失败: %w, 输出: %s", err, string(out))
	}

	// 设置 MTU（非致命，失败仅告警）
	if out, err := exec.Command("ifconfig", realName, "mtu", "1400").CombinedOutput(); err != nil {
		logger.Sugar.Warnf("设置 MTU 失败（可忽略）: %v, 输出: %s", err, string(out))
	}

	// 添加路由：让目标网段走 TUN
	if err := addRoute(cidr, realName); err != nil {
		ifce.Close()
		return nil, err
	}

	go func() {
		<-ctx.Done()
		logger.Sugar.Infof("正在关闭并销毁 TUN 设备 [%s]...", realName)
		removeRoute(cidr, realName)
		_ = ifce.Close()
	}()

	return ifce, nil
}

// addRoute macOS 版：route -n add -net <cidr> -interface <ifname>
func addRoute(cidr, ifName string) error {
	if cidr == "" || ifName == "" {
		return fmt.Errorf("cidr 和设备名不能为空")
	}

	// 先删后加，容忍"本来就不存在"
	_, _ = exec.Command("route", "-n", "delete", "-net", cidr, "-interface", ifName).CombinedOutput()

	cmd := exec.Command("route", "-n", "add", "-net", cidr, "-interface", ifName)
	out, err := cmd.CombinedOutput()
	if err != nil {
		// ifconfig 赋地址时可能已自动生成该网段的直连路由，容忍"已存在"
		if strings.Contains(strings.ToLower(string(out)), "exists") {
			logger.Sugar.Infof("路由 %s dev %s 已存在，跳过", cidr, ifName)
			return nil
		}
		return fmt.Errorf("添加路由 %s dev %s 失败: %w, 输出: %s", cidr, ifName, err, string(out))
	}
	logger.Sugar.Infof("已添加路由: %s dev %s", cidr, ifName)
	return nil
}

// removeRoute macOS 版：清理路由，失败仅告警（关闭接口也会顺带清掉）
func removeRoute(cidr, ifName string) {
	if cidr == "" || ifName == "" {
		return
	}
	cmd := exec.Command("route", "-n", "delete", "-net", cidr, "-interface", ifName)
	if out, err := cmd.CombinedOutput(); err != nil {
		logger.Sugar.Warnf("删除路由 %s dev %s 失败（可忽略）: %v, 输出: %s", cidr, ifName, err, string(out))
		return
	}
	logger.Sugar.Infof("已删除路由: %s dev %s", cidr, ifName)
}

// prefixLenFromCIDR 解析 IPv4 CIDR 的前缀长度，例如 "10.0.0.0/24" -> 24
func prefixLenFromCIDR(cidr string) (int, error) {
	_, ipNet, err := net.ParseCIDR(cidr)
	if err != nil {
		return 0, err
	}
	ones, bits := ipNet.Mask.Size()
	if bits == 0 || bits != 32 {
		return 0, fmt.Errorf("只支持 IPv4 CIDR: %s", cidr)
	}
	return ones, nil
}
