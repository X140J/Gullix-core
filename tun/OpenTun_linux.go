//go:build Linux

package tun

import (
	"context"
	"fmt"
)

// OpenTun Linux 版本的占位实现
func OpenTun(ctx context.Context, name string, virtualIP string) (interface{}, error) {
	//todo
	return nil, fmt.Errorf("当前 Linux 节点尚未启用 TUN 虚拟网卡模式，请走普通端口转发")
}
