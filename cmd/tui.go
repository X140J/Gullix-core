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

type connections struct {
	infos []*pb.InfoDTO
	mu    sync.Mutex
}

func (c *connections) refreshConnection(peers []*pb.InfoDTO) {
	c.mu.Lock()
	c.infos = peers
	c.mu.Unlock()
}

func (c *connections) infosNameToStrings() []string {
	var s []string
	for _, v := range c.infos {
		s = append(s, v.Name)
	}

	return s
}

func startTui(ctx context.Context, grpcCtx context.Context, wg *sync.WaitGroup, cancel context.CancelFunc, client pb.CoreEngineClient) error {
	var t *tui.TUI
	var refreshPanel func()
	var connection connections

	t = tui.New(tui.Config{
		StatusLeft:  "Gullix Console",
		StatusRight: "Ctrl+C to exit",
		OnSubmit: func(text string) {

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
				Args:        append(connection.infosNameToStrings()),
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
				Args:        connection.infosNameToStrings(),
				Handler: func(args string) {
					err := bash.RemoveConnect(args)
					if err != nil {
						t.AddMessage(tui.RoleSystem, fmt.Sprintf("%s", err))
					}
					refreshPanel()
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

	refreshPanel = func() {
		if p := t.Panel("conn-list"); p != nil {
			peers, err := client.GetAllConnections(grpcCtx, nil)
			if err != nil {
				logger.Sugar.Warnf("GetAllConnections ERROR:%s", err)
			}
			connection.refreshConnection(peers.List)
			var text strings.Builder
			text.WriteString(fmt.Sprintf("connect list: \n "))
			for _, v := range connection.infos {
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
