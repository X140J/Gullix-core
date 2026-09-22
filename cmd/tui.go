package cmd

import (
	"context"
	pb "core/core_grpc"
	"core/logger"
	"fmt"
	"strings"

	"github.com/paularlott/cli/tui"
)

func startTui(ctx context.Context, client pb.CoreEngineClient) error {
	var t *tui.TUI
	t = tui.New(tui.Config{
		StatusLeft:  "Gullix Console",
		StatusRight: "Ctrl+C to exit",
		OnSubmit: func(text string) {
			// 这里处理你输入的命令
			// 例如：通过 gRPC 发送命令

			t.AddMessage(tui.RoleSystem, "Executing: "+text)
		},
		Commands: []*tui.Command{
			{
				Name:        "connect",
				Description: "连接到指定的 gRPC 服务端，用法: connect <ip:port>",
				Handler: func(input string) {
					// 这里同样可以解析 input，但为了统一逻辑，建议复用 OnSubmit 的解析
					// 或者直接在这里调用解析函数
					parts := strings.Split(input, ":")
					if len(parts) > 1 {
						_, err := client.DirectConnect(ctx, &pb.DirectConnectRequest{Addr: input})
						if err != nil {
							logger.Sugar.Warnf("连接失败")
							t.AddMessage(tui.RoleSystem, fmt.Sprintf("连接失败 : %s", err))
							return
						}
					} else {
						t.AddMessage(tui.RoleSystem, "用法: connect <ip:port>")
					}
				},
			},

			{
				Name: "exit", Description: "退出", Handler: func(_ string) {
					t.Exit()
				},
			},
		},
	})

	listPanel := t.CreatePanel(tui.PanelConfig{
		Name:       "conn-list",
		Title:      "连接列表",
		Width:      -25,  // 宽度占终端宽度的25%
		MinWidth:   15,   // 最小宽度15列，小于此宽度会隐藏
		Scrollable: true, // 列表内容可滚动
	})

	t.AddLeft(listPanel)

	refreshPanel := func() {
		if p := t.Panel("conn-list"); p != nil {
			peers, err := client.GetAllConnections(ctx, nil)
			if err != nil {
				logger.Sugar.Warnf("GetAllConnections ERROR:%s", err)
			}
			var text string
			text += fmt.Sprintf("connect list: \n")
			for _, v := range peers.List {
				text += fmt.Sprintf("Name: %s | Addr: %s | Status: %s \n", v.Name, v.Addr, v.Status)
			}

			p.SetContent(text)
		}
	}

	refreshPanel()

	// 在后台 goroutine 中通过 t.AddMessage(tui.RoleSystem, "日志信息") 添加日志
	err := t.Run(ctx)
	if err != nil {
		logger.Sugar.Errorf("控制台开启失败: %s", err)
		return err
	}
	return nil
}
