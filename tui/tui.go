package tui

import (
	"context"
	pb "core/core_grpc"
	JettyNat "core/jetty_nat"
	"core/logger"
	"crypto/tls"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/paularlott/cli/tui"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

type connections struct {
	infos []*pb.InfoDTO
	mu    sync.Mutex
}

func (c *connections) refreshConnection(peers []*pb.InfoDTO) {
	c.mu.Lock()
	c.infos = cloneInfos(peers)
	c.mu.Unlock()
}

func (c *connections) infosNameToStrings() []string {
	c.mu.Lock()
	defer c.mu.Unlock()

	s := make([]string, 0, len(c.infos))
	for _, v := range c.infos {
		if v == nil {
			continue
		}
		s = append(s, v.Name)
	}

	return s
}

func (c *connections) snapshot() []*pb.InfoDTO {
	c.mu.Lock()
	defer c.mu.Unlock()
	return cloneInfos(c.infos)
}

func cloneInfos(infos []*pb.InfoDTO) []*pb.InfoDTO {
	cloned := make([]*pb.InfoDTO, 0, len(infos))
	for _, info := range infos {
		if info == nil {
			continue
		}
		cloned = append(cloned, proto.Clone(info).(*pb.InfoDTO))
	}
	return cloned
}

// newStatusUpdater coalesces high-frequency speed events into at most one
// panel redraw per interval, avoiding visible flicker on busy connections.
func newStatusUpdater(ctx context.Context, panel *tui.Panel, uiMu *sync.Mutex, active func() bool) (func(string), func()) {
	updates := make(chan string, 1)
	stop := make(chan struct{})
	done := make(chan struct{})
	var stopOnce sync.Once

	go func() {
		defer close(done)
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		latest := ""
		dirty := false
		for {
			select {
			case value := <-updates:
				latest = value
				dirty = true
			case <-ticker.C:
				if dirty {
					if uiMu != nil {
						uiMu.Lock()
					}
					if active == nil || active() {
						panel.SetContent(latest)
					}
					if uiMu != nil {
						uiMu.Unlock()
					}
					dirty = false
				}
			case <-ctx.Done():
				return
			case <-stop:
				return
			}
		}
	}()

	update := func(value string) {
		select {
		case updates <- value:
		default:
			select {
			case <-updates:
			default:
			}
			select {
			case updates <- value:
			default:
			}
		}
	}
	stopUpdate := func() {
		stopOnce.Do(func() { close(stop) })
		<-done
	}
	return update, stopUpdate
}

// newRefreshUpdater coalesces refresh requests so event bursts do not issue a
// blocking RPC and full panel redraw for every individual event.
func newRefreshUpdater(ctx context.Context, refresh func()) (func(), func()) {
	requests := make(chan struct{}, 1)
	stop := make(chan struct{})
	done := make(chan struct{})
	var stopOnce sync.Once

	go func() {
		defer close(done)
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		dirty := false
		for {
			select {
			case <-requests:
				dirty = true
			case <-ticker.C:
				if dirty {
					refresh()
					dirty = false
				}
			case <-ctx.Done():
				return
			case <-stop:
				return
			}
		}
	}()

	request := func() {
		select {
		case requests <- struct{}{}:
		default:
		}
	}
	stopUpdater := func() {
		stopOnce.Do(func() { close(stop) })
		<-done
	}
	return request, stopUpdater
}

func StartBash(ctx context.Context, wg *sync.WaitGroup, cancel context.CancelFunc) error {
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, runCancel := context.WithCancel(ctx)
	defer runCancel()
	stop := func() {
		runCancel()
		if cancel != nil {
			cancel()
		}
	}
	appCfg, err := JettyNat.LoadOrCreateConfig(JettyNat.ConfigPath)
	if err != nil {
		logger.Sugar.Error("加载/创建配置文件失败:", err)
		return err
	}
	tlsConfig := &tls.Config{
		InsecureSkipVerify: true, // 生产环境建议导出证书并正确验证
	}
	creds := credentials.NewTLS(tlsConfig)

	dialCtx, dialCancel := context.WithTimeout(runCtx, 5*time.Second)
	defer dialCancel()
	conn, err := grpc.DialContext(dialCtx,
		appCfg.Common.CoreGRPCAddr,
		grpc.WithTransportCredentials(creds),
		grpc.WithBlock(),
	)
	if err != nil {
		return fmt.Errorf("连接核心服务 %q 失败: %w", appCfg.Common.CoreGRPCAddr, err)
	}
	defer conn.Close()
	client := pb.NewCoreEngineClient(conn)

	ctxGrpc := metadata.AppendToOutgoingContext(
		runCtx,
		"x-gullix-key", appCfg.Key.PassKey, // 与服务器 CorePassKey 完全一致
	)

	err = startTui(runCtx, ctxGrpc, wg, stop, client)
	if err != nil {
		return err
	}

	return nil
}

func startTui(ctx context.Context, grpcCtx context.Context, wg *sync.WaitGroup, cancel context.CancelFunc, client pb.CoreEngineClient) error {
	var t *tui.TUI
	var refreshPanel func()
	var refeshStatusPanel func(s string)
	var statusUpdate func(string)
	var connection connections
	var refreshMu sync.Mutex
	var commandWG sync.WaitGroup
	var uiMu sync.Mutex
	var listPanel *tui.Panel
	var statusPanel *tui.Panel
	var stopRefreshUpdater = func() {}
	var stopStatusUpdater = func() {}
	var sub *subscriber
	var eventDone <-chan struct{}
	var uiActive atomic.Bool
	uiActive.Store(true)
	uiCtx, uiCancel := context.WithCancel(context.Background())
	var shutdownOnce sync.Once
	shutdown := func() {
		shutdownOnce.Do(func() {
			uiMu.Lock()
			uiActive.Store(false)
			uiMu.Unlock()
			uiCancel()
			if cancel != nil {
				cancel()
			}
			stopStatusUpdater()
			stopRefreshUpdater()
			if sub != nil {
				sub.Stop()
			}
			commandWG.Wait()
			if eventDone != nil {
				<-eventDone
			}
			// Exit only after every asynchronous writer has stopped. The TUI
			// library can then restore the alternate screen without late redraws.
			t.Exit()
		})
	}
	defer uiCancel()
	manager := &bashMrg{
		ctx:    grpcCtx,
		cancel: cancel,
		client: client,
	}
	uiMessage := func(role tui.MessageRole, content string) {
		if !uiActive.Load() {
			return
		}
		uiMu.Lock()
		defer uiMu.Unlock()
		if !uiActive.Load() {
			return
		}
		t.AddMessage(role, content)
	}

	t = tui.New(tui.Config{
		StatusLeft:  "Gullix 控制台",
		StatusRight: "Ctrl+C 退出",
		OnInterrupt: func() {
			shutdown()
		},
		OnSubmit: func(text string) {

		},
		Commands: []*tui.Command{
			{
				Name:        "connect",
				Description: "连接节点，例如: /connect 192.168.1.2:9000",
				Handler: func(input string) {
					err := manager.DirectConnect(input)
					if err != nil {
						uiMessage(tui.RoleSystem, fmt.Sprintf("连接失败 : %s", err))
						return
					}
				},
			},

			{
				Name:        "disconnect",
				Description: "断开节点，例如: /disconnect <名称>",
				Handler: func(args string) {
					err := manager.DisConnect(args)
					if err != nil {
						uiMessage(tui.RoleSystem, fmt.Sprintf("断开连接失败: %s", err))
						return
					}
					uiMessage(tui.RoleSystem, fmt.Sprintf("已发起断开: %s", args))
				},
			},

			{
				Name:        "link",
				Description: "通过节点建立连接，例如: /link <来源> <目标>",
				Handler: func(args string) {
					s := strings.Fields(args)
					if len(s) < 2 {
						uiMessage(tui.RoleSystem, "用法: /link <来源> <目标>")
						return
					}
					commandWG.Add(1)
					go func(from, target string) {
						defer commandWG.Done()
						err := manager.JettyConnect(from, target)
						if err != nil {
							uiMessage(tui.RoleSystem, fmt.Sprintf("建立连接失败: %s", err))
							return
						}
						uiMessage(tui.RoleSystem, fmt.Sprintf("已发起连接: %s -> %s", from, target))
					}(s[0], s[1])
				},
			},

			{
				Name:        "remove",
				Description: "断开并删除节点，例如: /remove <名称>",
				Handler: func(args string) {
					err := manager.RemoveConnect(args)
					if err != nil {
						uiMessage(tui.RoleSystem, fmt.Sprintf("%s", err))
						return
					}
					uiMessage(tui.RoleSystem, fmt.Sprintf("已发起删除: %s", args))
					refreshPanel()
				},
			},

			{
				Name:        "peers",
				Description: "查看节点的下级连接，例如: /peers <名称>",
				Handler: func(args string) {
					s, err := manager.GetInfoConnections(args)
					if err != nil {
						uiMessage(tui.RoleSystem, fmt.Sprintf("失败: %v", err))
						return
					}

					if len(s) == 0 {
						uiMessage(tui.RoleSystem, "该节点没有下级连接")
						return
					}
					uiMessage(tui.RoleSystem, fmt.Sprintf("下级连接 (%d): %s", len(s), strings.Join(s, "、")))
				},
			},

			{
				Name:        "forward",
				Description: "添加转发: /forward <tcp|udp> <IP> <备注> <端口|端口>",
				Args:        []string{"udp", "tcp"},
				Handler: func(args string) {
					a := strings.Fields(args)
					if len(a) < 4 {
						uiMessage(tui.RoleSystem, "用法: /forward <tcp|udp> <IP> <备注> <端口|端口>")
						return
					}
					err := manager.SetNewForwardServer(a[1], a[0], a[2], strings.Split(a[3], "|"))
					if err != nil {
						uiMessage(tui.RoleSystem, fmt.Sprintf("%s", err))
						return
					}
					uiMessage(tui.RoleSystem, "添加成功")
				},
			},

			{
				Name:        "tun",
				Description: "和节点开启组网，例如: /tun <名称>",
				Handler: func(args string) {
					err := manager.StartTun(args)
					if err != nil {
						uiMessage(tui.RoleSystem, fmt.Sprintf("组网失败: %s", err))
						return
					}
					uiMessage(tui.RoleSystem, fmt.Sprintf("已发起组网: %s", args))
				},
			},

			{
				Name:        "pubkey",
				Description: "使用公钥寻找连接，例如: /pubkey <公钥>",
				Args:        []string{},
				Handler: func(args string) {
					err := manager.ToPubKeyConnect(args)
					if err != nil {
						uiMessage(tui.RoleSystem, fmt.Sprintf("连接失败: %s", err))
						return
					}
					uiMessage(tui.RoleSystem, "已发起公钥连接")
				},
			},

			{
				Name: "exit", Description: "退出", Handler: func(_ string) {
					shutdown()
				},
			},
		},
	})
	listPanel = t.CreatePanel(tui.PanelConfig{
		Name:       "conn-list",
		Title:      "连接",
		Width:      -28,
		MinWidth:   22,
		Scrollable: true,
	})
	statusPanel = t.CreatePanel(tui.PanelConfig{
		Name:       "status",
		Title:      "状态",
		Width:      -30,
		MinWidth:   15,
		Scrollable: false,
	})

	refreshPanel = func() {
		if !uiActive.Load() {
			return
		}
		refreshMu.Lock()
		defer refreshMu.Unlock()

		if !uiActive.Load() {
			return
		}
		if p := listPanel; p != nil {
			refreshCtx, refreshCancel := context.WithTimeout(grpcCtx, 5*time.Second)
			defer refreshCancel()
			peers, err := client.GetAllConnections(refreshCtx, nil)
			if err != nil {
				logger.Sugar.Warnf("GetAllConnections ERROR:%s", err)
				uiMessage(tui.RoleSystem, fmt.Sprintf("刷新连接列表失败: %s", err))
				return
			}
			if peers == nil {
				logger.Sugar.Warn("GetAllConnections returned nil response")
				uiMessage(tui.RoleSystem, "刷新连接列表失败: 核心服务返回空响应")
				return
			}
			connection.refreshConnection(peers.List)
			if !uiActive.Load() {
				return
			}
			uiMu.Lock()
			if uiActive.Load() {
				p.SetContent(formatConnectionList(connection.snapshot()))
			}
			uiMu.Unlock()
		}
	}
	refeshStatusPanel = func(s string) {
		if !uiActive.Load() {
			return
		}
		p := t.Panel("status")
		if p == nil {
			return
		}
		uiMu.Lock()
		defer uiMu.Unlock()
		if uiActive.Load() {
			p.SetContent(s)
		}
	}
	defer cleanupTerminal(os.Stdout)
	runDone := make(chan error, 1)
	go func() {
		runDone <- t.Run(ctx)
	}()

	// Wait until Run has entered the alternate screen. Adding panels before
	// Run causes the library to redraw onto the user's normal terminal.
	for {
		width, height := t.TerminalSize()
		if width >= 10 && height >= 5 {
			// TerminalSize is updated before the dependency's first draw. Keep
			// it stable for a short interval so panels attach inside alt-screen.
			stableSince := time.Now()
			stableWidth, stableHeight := width, height
			for time.Since(stableSince) < 50*time.Millisecond {
				select {
				case err := <-runDone:
					return err
				case <-ctx.Done():
					shutdown()
					return <-runDone
				case <-time.After(10 * time.Millisecond):
				}
				currentWidth, currentHeight := t.TerminalSize()
				if currentWidth != stableWidth || currentHeight != stableHeight {
					stableSince = time.Now()
					stableWidth, stableHeight = currentWidth, currentHeight
				}
			}
			break
		}
		select {
		case err := <-runDone:
			return err
		case <-ctx.Done():
			shutdown()
			return <-runDone
		case <-time.After(10 * time.Millisecond):
		}
	}

	if !uiActive.Load() || ctx.Err() != nil {
		shutdown()
		return <-runDone
	}

	// Panels are attached only after Run has entered and drawn the alternate
	// screen. Unlike redirecting os.Stdout, this does not affect other writers.
	t.AddLeft(listPanel)
	t.AddRight(statusPanel)
	uiMessage(tui.RoleSystem, "输入 / 打开命令面板 · ↑↓ 选择 · Tab 补全 · Enter 执行 · Ctrl+C 退出")
	refreshConnections := refreshPanel
	refreshPanel, stopRefreshUpdater = newRefreshUpdater(ctx, refreshConnections)
	refreshPanel()
	statusUpdate, stopStatusUpdater = newStatusUpdater(uiCtx, statusPanel, &uiMu, uiActive.Load)
	refeshStatusPanel = statusUpdate
	statusUpdate(MashStatusPanel(coreStatus{
		alive:      false,
		connectNum: 0,
		forwardNum: 0,
		speed:      currentSpeed{Up: 0, Down: 0},
	}))

	sub = subscriberBroker(manager.client, grpcCtx, wg)
	eventDone = StartEventForwarder(uiCtx, wg, t, sub, refreshPanel, refeshStatusPanel, &uiMu)
	if !uiActive.Load() {
		shutdown()
		return <-runDone
	}
	parentDone := make(chan struct{})
	defer close(parentDone)
	go func() {
		select {
		case <-ctx.Done():
			shutdown()
		case <-parentDone:
		}
	}()

	err := <-runDone
	shutdown()
	if sub != nil {
		sub.Wait()
	}
	if err != nil {
		logger.Sugar.Errorf("控制台开启失败: %s", err)
		return err
	}
	return nil
}

func MashStatusPanel(s coreStatus) string {
	marker := "○"
	if s.alive {
		marker = "●"
	}
	return fmt.Sprintf(
		"核心状态\n"+
			"%s 状态: %s\n\n"+
			"连接节点  %v\n"+
			"端口转发  %v\n"+
			"\n实时速度\n"+
			"↑ 上传  %s\n"+
			"↓ 下载  %s\n",
		marker,
		formatStatusValue(s.alive),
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
