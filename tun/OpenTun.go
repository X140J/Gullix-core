//go:build !windows && !Linux

package tun

import (
	"context"
	"fmt"
)

func OpenTun(ctx context.Context, name string, virtualIP string) (interface{}, error) {
	//todo
	return nil, fmt.Errorf("当前 系统 节点尚未适配 TUN 虚拟网卡模式，请走普通端口转发")
}
