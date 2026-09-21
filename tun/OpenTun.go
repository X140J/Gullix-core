//go:build !windows

package tun

import (
	"context"
	"fmt"
)

// OpenTun Linux 版本的占位实现
func OpenTun(ctx context.Context, name string, virtualIP string) (interface{}, error) {
	// Linux 下的 TUN 机制与 Windows 完全不同 (通常使用 ip tuntap 或 netlink)
	// 目前为了让核心网关先能在 Linux 跑起来，我们先返回一个拦截报错
	return nil, fmt.Errorf("当前 Linux 节点尚未启用 TUN 虚拟网卡模式，请走普通端口转发")
}
