package tui

import (
	"context"
	pb "core/core_grpc"
	JettyNat "core/jetty_nat"
	"core/logger"
	"crypto/tls"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/paularlott/cli/tui"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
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

func StartBash(ctx context.Context, wg *sync.WaitGroup, cancel context.CancelFunc) error {
	appCfg, err := JettyNat.LoadOrCreateConfig(JettyNat.ConfigPath)
	if err != nil {
		logger.Sugar.Error("加载/创建配置文件失败:", err)
		return err
	}
	tlsConfig := &tls.Config{
		InsecureSkipVerify: true, // 生产环境建议导出证书并正确验证
	}
	creds := credentials.NewTLS(tlsConfig)

	conn, err := grpc.DialContext(ctx,
		appCfg.Common.CoreGRPCAddr,
		grpc.WithTransportCredentials(creds),
		grpc.WithBlock(), // 可选：阻塞直到连接成功
		grpc.WithTimeout(5*time.Second),
	)
	if err != nil {
		panic(err)
	}
	client := pb.NewCoreEngineClient(conn)

	ctxGrpc := metadata.AppendToOutgoingContext(
		context.Background(),
		"x-gullix-key", appCfg.Key.PassKey, // 与服务器 CorePassKey 完全一致
	)

	bash = new(bashMrg{
		ctx:    ctxGrpc,
		client: client,
		cancel: cancel,
	})
	err = startTui(ctx, ctxGrpc, wg, cancel, client)
	if err != nil {
		return err
	}

	return nil
}

func startTui(ctx context.Context, grpcCtx context.Context, wg *sync.WaitGroup, cancel context.CancelFunc, client pb.CoreEngineClient) error {
	var t *tui.TUI
	var refreshPanel func()
	var refeshStatusPanel func(s string)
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
				Name:        "JettyConnect",
				Description: "从已连接的节点连接其已连接的节点，用法: JettyConnect <Name> <Name>",
				Args:        connection.infosNameToStrings(),
				Handler: func(args string) {
					s := strings.Fields(args)
					if len(s) < 2 {
						return
					}
					go func() {
						err := bash.JettyConnect(s[0], s[1])
						if err != nil {
							t.AddMessage(tui.RoleSystem, fmt.Sprintf("%s", err))
						}
					}()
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
				Name:        "GetPeerConnections",
				Description: "获取对方已连接列表，用法: GetPeerConnections <name>",
				Args:        connection.infosNameToStrings(),
				Handler: func(args string) {
					s, err := bash.GetInfoConnections(args)
					if err != nil {
						t.AddMessage(tui.RoleSystem, fmt.Sprintf("失败: %v", err))
						return
					}

					t.AddMessage(tui.RoleSystem, fmt.Sprintf("%v", s))
				},
			},

			{
				Name:        "SetForwardServers",
				Description: "添加端口转发服务，用法: SetForwardServers <tcp/udp> <IP> <备注> <Ports...(使用|分隔)>",
				Args:        []string{"udp", "tcp"},
				Handler: func(args string) {
					a := strings.Fields(args)
					if len(a) < 4 {
						t.AddMessage(tui.RoleSystem, fmt.Sprintf("错误用法, 用法: SetForwardServers <tcp/udp> <IP> <备注> <Ports...(使用|分隔)>"))
						return
					}
					err := bash.SetNewForwardServer(a[1], a[0], a[2], strings.Split(a[3], "|"))
					if err != nil {
						t.AddMessage(tui.RoleSystem, fmt.Sprintf("%s", err))
						return
					}
					t.AddMessage(tui.RoleSystem, "添加成功")
				},
			},

			{
				Name:        "StartTun",
				Description: "和一位用户开启组网",
				Args:        connection.infosNameToStrings(),
				Handler: func(args string) {
					err := bash.StartTun(args)
					if err != nil {
						t.AddMessage(tui.RoleSystem, fmt.Sprintf("组网失败: %s", err))
					}
				},
			},

			{
				Name:        "ToPubKeyConnect",
				Description: "使用对方公钥进行寻找连接",
				Args:        []string{},
				Handler: func(args string) {
					err := bash.ToPubKeyConnect(args)
					if err != nil {
						t.AddMessage(tui.RoleSystem, fmt.Sprintf("连接失败: %s", err))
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
		Width:      -20,  // 宽度占终端宽度的25%
		MinWidth:   1,    // 最小宽度15列，小于此宽度会隐藏
		Scrollable: true, // 列表内容可滚动
	})
	statusPanel := t.CreatePanel(tui.PanelConfig{
		Name:       "status",
		Width:      20,
		MinWidth:   1,
		Scrollable: false,
		Title:      "核心状态",
	})

	t.AddLeft(listPanel)
	t.AddRight(statusPanel)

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
	refeshStatusPanel = func(s string) {
		p := t.Panel("status")
		if p == nil {
			return
		}
		p.SetContent(s)
	}

	refreshPanel()
	refeshStatusPanel(MashStatusPanel(coreStatus{
		alive:      false,
		connectNum: 0,
		forwardNum: 0,
		speed:      currentSpeed{Up: 0, Down: 0},
	}))

	StartEventForwarder(ctx, wg, t, subscriberBroker(bash.client, grpcCtx, wg), refreshPanel, refeshStatusPanel)

	err := t.Run(ctx)
	if err != nil {
		logger.Sugar.Errorf("控制台开启失败: %s", err)
		return err
	}
	return nil
}

func MashStatusPanel(s coreStatus) string {
	var status string
	if s.alive {
		status = tui.Styled(tui.Color(0x7EC87A), "Alive")
	} else {
		status = tui.Styled(tui.Color(0xFF4500), "Dead")
	}

	return fmt.Sprintf(
		"Core Status: %s\n"+
			"Total:\n"+
			"  Connections:    %v\n"+
			"  ForwardServers: %v\n"+
			"CurrentSpeed:\n"+
			"  UP:   %s\n"+
			"  DOWN: %s\n",
		status,
		s.connectNum,
		s.forwardNum,
		FormatBytesPerSec(s.speed.Up),
		FormatBytesPerSec(s.speed.Down),
	)
}

// FormatBytesPerSec 将字节/秒格式化为人类可读的字符串
func FormatBytesPerSec(bps uint64) string {
	const (
		KB = 1024.0
		MB = KB * 1024
		GB = MB * 1024
	)
	b := float64(bps)
	switch {
	case b >= GB:
		return fmt.Sprintf("%6.2f GB/s", b/GB)
	case b >= MB:
		return fmt.Sprintf("%6.2f MB/s", b/MB)
	case b >= KB:
		return fmt.Sprintf("%6.2f KB/s", b/KB)
	default:
		return fmt.Sprintf("%6.0f B/s", b)
	}
}
