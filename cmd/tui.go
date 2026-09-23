package cmd

import (
	"context"
	pb "core/core_grpc"
	"core/logger"
	"fmt"
	"strings"
	"sync"

	"github.com/paularlott/cli/tui"
)

func startTui(ctx context.Context, grpcCtx context.Context, wg *sync.WaitGroup, cancel context.CancelFunc, client pb.CoreEngineClient) error {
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
				Name:        "DirectConnect",
				Description: "连接到指定的 gRPC 服务端，用法: connect <ip:port>",
				Handler: func(input string) {
					err := bash.DirectConnect(input)
					if err != nil {
						t.AddMessage(tui.RoleSystem, fmt.Sprintf("连接失败 : %s", err))
						return
					}
				},
			},

			{
				Name:        "DisConnect",
				Description: "主动断开连接，用法: DisConnect <name>",
				Handler: func(args string) {
					err := bash.DisConnect(args)
					if err != nil {
						t.AddMessage(tui.RoleSystem, fmt.Sprintf("断开连接失败: %s", err))
					}
				},
			},

			{
				Name:        "RemoveConnect",
				Description: "主动断开并删除连接，用法: RemoveConnect <name>",
				Handler: func(args string) {
					err := bash.RemoveConnect(args)
					if err != nil {
						t.AddMessage(tui.RoleSystem, fmt.Sprintf("%s", err))
					}
				},
			},

			{
				Name: "exit", Description: "退出", Handler: func(_ string) {
					t.Exit()
					cancel()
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
			peers, err := client.GetAllConnections(grpcCtx, nil)
			if err != nil {
				logger.Sugar.Warnf("GetAllConnections ERROR:%s", err)
			}
			var text strings.Builder
			text.WriteString(fmt.Sprintf("connect list: \n "))
			for _, v := range peers.List {
				text.WriteString(fmt.Sprintf("Name: %s\n  Addr: %s\n  Status: %s\n ", v.Name, v.Addr, v.Status))
			}

			p.SetContent(text.String())
		}
	}

	refreshPanel()

	StartEventForwarder(ctx, wg, t, subscriberBroker(ctx, wg), refreshPanel)

	err := t.Run(ctx)
	if err != nil {
		logger.Sugar.Errorf("控制台开启失败: %s", err)
		return err
	}
	return nil
}
