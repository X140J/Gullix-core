//go:build !windows && !linux

package tun

import (
	"context"
	"fmt"
)

func OpenTun(ctx context.Context, name string, virtualIP string) (interface{}, error) {
	//todo:多系统适配
	return nil, fmt.Errorf("当前 系统 节点尚未适配 TUN 虚拟网卡模式，请走普通端口转发")
}
