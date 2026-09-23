package cmd

import (
	"context"
	pb "core/core_grpc"
	"core/logger"
	"fmt"
	"os"
	"strings"
	"sync"
	"syscall"

	"github.com/paularlott/cli/tui"
)

func startTui(ctx context.Context, grpcCtx context.Context, wg *sync.WaitGroup, sig chan os.Signal, client pb.CoreEngineClient) error {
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
						_, err := client.DirectConnect(grpcCtx, &pb.DirectConnectRequest{Addr: input})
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
					wg.Go(func() {
						t.Exit()
						sig <- syscall.SIGTERM
					})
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
			text.WriteString(fmt.Sprintf("connect list: \n"))
			for _, v := range peers.List {
				text.WriteString(fmt.Sprintf("Name: %s | Addr: %s | Status: %s \n", v.Name, v.Addr, v.Status))
			}

			p.SetContent(text.String())
		}
	}

	refreshPanel()

	StartEventForwarder(ctx, wg, t, subscriberBroker(ctx, wg))

	err := t.Run(ctx)
	if err != nil {
		logger.Sugar.Errorf("控制台开启失败: %s", err)
		return err
	}
	return nil
}
