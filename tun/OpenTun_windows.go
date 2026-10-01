//go:build windows

package tun

import (
	"context"
	"fmt"
	"log"
	"os/exec"
	"time"

	"golang.zx2c4.com/wintun"
)

// OpenTun Windows 版本
func OpenTun(ctx context.Context, name string, virtualIP string) (any, error) {
	// 1. 创建虚拟网卡
	adapter, err := wintun.CreateAdapter(name, "Wintun", nil)
	if err != nil {
		return nil, fmt.Errorf("创建虚拟网卡失败: %v", err)
	}

	// 2. 启动网卡会话 (只有启动了 Session，网卡状态才会变成 Up，才能配 IP)
	session, err := adapter.StartSession(0x800000) // 8MB 环形缓冲区
	if err != nil {
		adapter.Close() // 启动失败时及时清理
		return nil, fmt.Errorf("启动网卡会话失败: %v", err)
	}

	// 3. 配置静态 IP (注意：动态拼接 name 和 virtualIP)
	cmd := exec.Command("netsh", "interface", "ip", "set", "address",
		"name="+name, "static", virtualIP, "255.255.255.0")
	if err := cmd.Run(); err != nil {
		session.End()
		adapter.Close()
		return nil, fmt.Errorf("配置 IP 失败: %v", err)
	}

	// ==========================================
	// ⏳ 核心时序调整：等待 Windows 网络堆栈就绪
	// ==========================================
	// netsh 执行完后，Windows 还需要一点时间更新路由表和触发网卡事件。
	// 如果不等待，上层代码立刻去 net.Listen 会因为找不到 IP 而崩溃。
	time.Sleep(2 * time.Second)

	err = AddHost(virtualIP, name)
	if err != nil {
		log.Println(err)
	}
	// 4. 监听外部的退出信号，优雅销毁网卡
	go func() {
		<-ctx.Done() // 阻塞等待关闭信号
		log.Printf("正在关闭并销毁虚拟网卡 [%s]...\n", name)
		RemoveHost(name)
		session.End()
		adapter.Close()
	}()

	// 5. 将 session 交给外层，外层拿到后就可以去写死循环读写数据包了
	return &session, nil
}
