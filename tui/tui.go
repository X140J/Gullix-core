/*
   Copyright (C) 2026  X140J

   This program is free software: you can redistribute it and/or modify
   it under the terms of the GNU Affero General Public License as published by
   the Free Software Foundation, either version 3 of the License, or
   (at your option) any later version.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU Affero General Public License for more details.

   You should have received a copy of the GNU Affero General Public License
   along with this program.  If not, see <https://www.gnu.org/licenses/>.
*/

package tui

import (
	"context"
	pb "core/core_grpc"
	JettyNat "core/jetty_nat"
	"core/logger"
	"core/version"
	"crypto/tls"
	"fmt"
	"os"
	"strings"
	"sync"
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
func newStatusUpdater(ctx context.Context, panel *tui.Panel, gate *uiGate) (func(string), func()) {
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
					if gate != nil {
						gate.do(ctx, func() {
							panel.SetContent(latest)
						})
					} else {
						panel.SetContent(latest)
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
	appCfg, err := JettyNat.LoadConfig(JettyNat.ConfigPath)
	if err != nil {
		logger.Sugar.Error("Failed to load config:", err)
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
		return fmt.Errorf("Failed to connect to core service %q: %w", appCfg.Common.CoreGRPCAddr, err)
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
	commandCtx, cancelCommands := context.WithCancel(grpcCtx)
	defer cancelCommands()

	var listPanel *tui.Panel
	var statusPanel *tui.Panel
	var topology *topologyView
	var stopRefreshUpdater = func() {}
	var stopStatusUpdater = func() {}
	var sub *subscriber
	var eventDone <-chan struct{}
	gate := newUIGate()
	uiCtx, uiCancel := context.WithCancel(ctx)
	runCtx, runCancel := context.WithCancel(ctx)
	var shutdownOnce sync.Once
	shutdown := func() {
		shutdownOnce.Do(func() {
			cancelCommands()
			uiCancel()
			gate.stop()
			if cancel != nil {
				cancel()
			}
			stopStatusUpdater()
			if topology != nil {
				topology.shutdown()
			}
			stopRefreshUpdater()
			if sub != nil {
				sub.Stop()
				sub.Wait()
			}
			commandWG.Wait()
			if eventDone != nil {
				<-eventDone
			}
			runCancel()
			// Exit only after every asynchronous writer has stopped. The TUI
			// library can then restore the alternate screen without late redraws.
			t.Exit()
		})
	}
	defer uiCancel()
	manager := &bashMrg{
		ctx:    commandCtx,
		cancel: cancel,
		client: client,
	}
	uiMessage := func(role tui.MessageRole, content string) {
		gate.do(uiCtx, func() {
			t.AddMessage(role, content)
		})
	}

	t = tui.New(tui.Config{
		StatusLeft:  "Gullix Console " + version.Short(),
		StatusRight: "Ctrl+C Quit",
		OnInterrupt: func() {
			shutdown()
		},
		OnSubmit: func(text string) {

		},
		Commands: []*tui.Command{
			{
				Name:        "map",
				Description: "Open or refresh the network topology",
				Handler:     func(_ string) { topology.open() },
			},
			{
				Name:        "connections",
				Description: "Return to the connection list",
				Handler: func(_ string) {
					topology.showConnections(connection.snapshot, true)
				},
			},
			{
				Name:        "connect",
				Description: "Connect by address or public key: /connect <host:port|public-key> (automatic relay fallback)",
				Handler: func(input string) {
					args := strings.Fields(input)
					if len(args) != 1 {
						uiMessage(tui.RoleSystem, "Usage: /connect <host:port|public-key>")
						return
					}
					commandWG.Add(1)
					go func(target string) {
						defer commandWG.Done()
						if err := manager.Connect(target); err != nil {
							uiMessage(tui.RoleSystem, fmt.Sprintf("Connection failed: %s", err))
							return
						}
						uiMessage(tui.RoleSystem, fmt.Sprintf("Connected: %s", target))
						refreshPanel()
					}(args[0])
				},
			},

			{
				Name:        "disconnect",
				Description: "Disconnect a node, e.g. /disconnect <name>",
				Handler: func(args string) {
					err := manager.DisConnect(args)
					if err != nil {
						uiMessage(tui.RoleSystem, fmt.Sprintf("Disconnect failed: %s", err))
						return
					}
					uiMessage(tui.RoleSystem, fmt.Sprintf("Disconnect requested: %s", args))
				},
			},

			{
				Name:        "link",
				Description: "Connect two nodes, e.g. /link <source> <target>",
				Handler: func(args string) {
					s := strings.Fields(args)
					if len(s) < 2 {
						uiMessage(tui.RoleSystem, "Usage: /link <source> <target>")
						return
					}
					commandWG.Add(1)
					go func(from, target string) {
						defer commandWG.Done()
						err := manager.JettyConnect(from, target)
						if err != nil {
							uiMessage(tui.RoleSystem, fmt.Sprintf("Link failed: %s", err))
							return
						}
						uiMessage(tui.RoleSystem, fmt.Sprintf("Link requested: %s -> %s", from, target))
					}(s[0], s[1])
				},
			},

			{
				Name:        "remove",
				Description: "Disconnect and remove a node, e.g. /remove <name>",
				Handler: func(args string) {
					err := manager.RemoveConnect(args)
					if err != nil {
						uiMessage(tui.RoleSystem, fmt.Sprintf("%s", err))
						return
					}
					uiMessage(tui.RoleSystem, fmt.Sprintf("Removal requested: %s", args))
					refreshPanel()
				},
			},

			{
				Name:        "peers",
				Description: "List a node's peers, e.g. /peers <name>",
				Handler: func(args string) {
					s, err := manager.GetInfoConnections(args)
					if err != nil {
						uiMessage(tui.RoleSystem, fmt.Sprintf("Request failed: %v", err))
						return
					}

					if len(s) == 0 {
						uiMessage(tui.RoleSystem, "This node has no peers")
						return
					}
					uiMessage(tui.RoleSystem, fmt.Sprintf("Peers (%d): %s", len(s), strings.Join(s, ", ")))
				},
			},

			{
				Name:        "forward",
				Description: "Add a forward: /forward <tcp|udp> <IP> <label> <port|port>",
				Args:        []string{"udp", "tcp"},
				Handler: func(args string) {
					a := strings.Fields(args)
					if len(a) < 4 {
						uiMessage(tui.RoleSystem, "Usage: /forward <tcp|udp> <IP> <label> <port|port>")
						return
					}
					err := manager.SetNewForwardServer(a[1], a[0], a[2], strings.Split(a[3], "|"))
					if err != nil {
						uiMessage(tui.RoleSystem, fmt.Sprintf("%s", err))
						return
					}
					uiMessage(tui.RoleSystem, "Forward added")
				},
			},

			{
				Name:        "toforward",
				Description: "Add a forward: /forward <target name> <forward name> <tcp|udp> <LAddr> <RAddr> <notice>",
				Handler: func(args string) {
					a := strings.Fields(args)
					if len(a) < 6 {
						uiMessage(tui.RoleSystem, "Usage: /forward <tcp|udp> <IP> <label> <port|port>")
						return
					}
					err := manager.StartForwardByName(a[0], a[1], a[2], a[3], a[4], a[5])
					if err != nil {
						uiMessage(tui.RoleSystem, fmt.Sprintf("%s", err))
						return
					}
					uiMessage(tui.RoleSystem, "Forward started")
				},
			},

			{
				Name:        "tun",
				Description: "Start a tunnel with a node, e.g. /tun <name>",
				Handler: func(args string) {
					err := manager.StartTun(args)
					if err != nil {
						uiMessage(tui.RoleSystem, fmt.Sprintf("Tunnel failed: %s", err))
						return
					}
					uiMessage(tui.RoleSystem, fmt.Sprintf("Tunnel requested: %s", args))
				},
			},

			{
				Name:        "relayConnect",
				Description: "To use relay to connect a peer, e.g. /relayConnect <RelayPubKey> <ToPubKey>",
				Handler: func(args string) {
					a := strings.Fields(args)
					if len(a) < 2 {
						uiMessage(tui.RoleSystem, fmt.Sprintf("/relayConnect <RelayPubKey> <ToPubKey>"))
						return
					}
					err := manager.StartRelayConnect(a[0], a[1])
					if err != nil {
						uiMessage(tui.RoleSystem, fmt.Sprintf("Relay connect failed: %s", err))
					}
				},
			},

			{
				Name:        "relayConnectAuto",
				Description: "To use a auto choose relay to connect a peer, e.g. /relayConnectAuto <ToPubKey>",
				Handler: func(args string) {
					err := manager.StartAutoRelayConnect(args)
					if err != nil {
						uiMessage(tui.RoleSystem, fmt.Sprintf("Relay connect failed: %s", err))
					}
				},
			},

			{
				Name:        "reAutoConnect",
				Description: "重新连接autoconn的目标",
				Handler: func(args string) {
					manager.StartReAutoConnect()
					uiMessage(tui.RoleSystem, fmt.Sprintf("restart autoconnect"))
				},
			},

			{
				Name: "exit", Description: "Quit", Handler: func(_ string) {
					shutdown()
				},
			},
		},
	})
	listPanel = t.CreatePanel(tui.PanelConfig{
		Name:       "conn-list",
		Title:      "Connections",
		Width:      -28,
		MinWidth:   22,
		Scrollable: true,
	})
	topology = newTopologyView(commandCtx, client, listPanel, gate)
	statusPanel = t.CreatePanel(tui.PanelConfig{
		Name:       "status",
		Title:      "Status",
		Width:      -30,
		MinWidth:   15,
		Scrollable: true,
	})

	refreshPanel = func() {
		refreshMu.Lock()
		defer refreshMu.Unlock()
		refreshCtx, refreshCancel := context.WithTimeout(commandCtx, 5*time.Second)
		defer refreshCancel()
		peers, err := client.GetAllConnections(refreshCtx, nil)
		if err != nil {
			if commandCtx.Err() == nil {
				logger.Sugar.Warnf("GetAllConnections ERROR:%s", err)
				uiMessage(tui.RoleSystem, fmt.Sprintf("Failed to refresh connections: %s", err))
			}
			return
		}
		if peers == nil {
			logger.Sugar.Warn("GetAllConnections returned nil response")
			uiMessage(tui.RoleSystem, "Failed to refresh connections: core returned an empty response")
			return
		}
		connection.refreshConnection(peers.List)
		topology.showConnections(connection.snapshot, false)
	}
	refeshStatusPanel = func(s string) {
		p := t.Panel("status")
		if p == nil {
			return
		}
		gate.do(uiCtx, func() {
			p.SetContent(s)
		})
	}
	// Panel attachment can draw before Run enters the alternate screen. Clear
	// the viewport on every return, after shutdown and library restoration.
	defer clearTerminalScreen(os.Stdout)
	defer shutdown()
	t.AddLeft(listPanel)
	t.AddRight(statusPanel)
	uiMessage(tui.RoleSystem, "Type / for commands · /map opens topology · Ctrl+C quits")
	refreshConnections := refreshPanel
	refreshPanel, stopRefreshUpdater = newRefreshUpdater(ctx, refreshConnections)
	refreshPanel()
	statusUpdate, stopStatusUpdater = newStatusUpdater(uiCtx, statusPanel, gate)
	refeshStatusPanel = statusUpdate
	statusUpdate(MashStatusPanel(coreStatus{
		alive:      false,
		connectNum: 0,
		forwardNum: 0,
		speed:      currentSpeed{Up: 0, Down: 0},
	}))

	sub = subscriberBroker(manager.client, grpcCtx, wg)
	eventDone = StartEventForwarder(uiCtx, wg, t, sub, refreshPanel, refeshStatusPanel, gate)
	if ctx.Err() != nil {
		shutdown()
		return ctx.Err()
	}
	watchDone := make(chan struct{})
	watchStop := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-ctx.Done():
			shutdown()
		case <-watchStop:
		}
	}()
	err := t.Run(runCtx)
	close(watchStop)
	<-watchDone
	shutdown()
	if sub != nil {
		sub.Wait()
	}
	if err != nil {
		logger.Sugar.Errorf("Failed to start console: %s", err)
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
		"Core Status\n"+
			"%s State: %s\n\n"+
			"Connections  %v\n"+
			"Port Forwards  %v\n"+
			"Network  %s\n"+
			"\nLive Traffic\n"+
			"↑ Upload    %s\n"+
			"↓ Download  %s\n",
		marker,
		formatStatusValue(s.alive),
		s.connectNum,
		s.forwardNum,
		formatNetworkStatus(s.network),
		FormatBytesPerSec(s.speed.Up),
		FormatBytesPerSec(s.speed.Down),
	)
}

// FormatBytesPerSec formats bytes per second as a human-readable string.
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
