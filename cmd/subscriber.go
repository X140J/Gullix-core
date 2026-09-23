package cmd

import (
	"context"
	"core/jetty_nat"
	"core/logger"
	"fmt"
	"sync"

	"github.com/paularlott/cli/tui"
)

type tuiMessage struct {
	role    tui.MessageRole
	content string
}

type subscriber struct {
	NewConnectCh    chan *JettyNat.Info
	NewDisconnectCh chan *JettyNat.Info
	NewForwardCh    chan *JettyNat.Forward
	NewDisForwardCh chan *JettyNat.Forward
}

func subscriberBroker(ctx context.Context, wg *sync.WaitGroup) subscriber {
	sub := subscriber{
		NewConnectCh:    JettyNat.NewConnectCh.Subscribe(),
		NewDisconnectCh: JettyNat.NewDisconnectCh.Subscribe(),
		NewForwardCh:    JettyNat.NewForwardCh.Subscribe(),
		NewDisForwardCh: JettyNat.NewDisForwardCh.Subscribe(),
	}

	wg.Go(func() {
		<-ctx.Done()
		JettyNat.NewConnectCh.Unsubscribe(sub.NewConnectCh)
		JettyNat.NewDisconnectCh.Unsubscribe(sub.NewDisconnectCh)
		JettyNat.NewForwardCh.Unsubscribe(sub.NewForwardCh)
		JettyNat.NewDisForwardCh.Unsubscribe(sub.NewDisForwardCh)
		logger.Sugar.Infoln("消息订阅已退出")
	})

	return sub
}

// StartEventForwarder 启动一个 goroutine，将 JettyNat 事件转发到 TUI 消息通道
func StartEventForwarder(ctx context.Context, wg *sync.WaitGroup, t *tui.TUI, sub subscriber, ref func()) {
	msgCh := make(chan tuiMessage, 100) // 带缓冲的消息通道
	wg.Go(func() {
		defer close(msgCh)
		for {
			select {
			case <-ctx.Done():
				logger.Sugar.Infoln("CLI 消息发送已停止")
				return
			case n, ok := <-sub.NewConnectCh:
				if !ok {
					return // 频道已关闭
				}
				msgCh <- tuiMessage{tui.RoleSystem, fmt.Sprintf("NewConnection: %s", n.Name)}
				ref()
			case n, ok := <-sub.NewDisconnectCh:
				if !ok {
					return
				}
				msgCh <- tuiMessage{tui.RoleSystem, fmt.Sprintf("%s DisConnected", n.Name)}
				ref()
			case n, ok := <-sub.NewForwardCh:
				if !ok {
					return
				}
				msgCh <- tuiMessage{tui.RoleSystem, fmt.Sprintf("NewForward: %s ,Proto: %s,Addr: %s -> %s,Target: %s", n.Name, n.Info.Proto, n.Info.LAddr, n.Info.RAddr, n.Target.Name)}
				ref()
			case n, ok := <-sub.NewDisForwardCh:
				if !ok {
					return
				}
				msgCh <- tuiMessage{tui.RoleSystem, fmt.Sprintf("DisForward: %s ,Proto: %s,Addr: %s -> %s,Target: %s", n.Name, n.Info.Proto, n.Info.LAddr, n.Info.RAddr, n.Target.Name)}
				ref()
			}
		}
	})

	wg.Go(func() {
		for {
			select {
			case <-ctx.Done():
				logger.Sugar.Infoln("CLI 消息通道已停止")
				return
			case msg, ok := <-msgCh:
				if !ok {
					return
				}
				t.AddMessage(msg.role, msg.content)
			}
		}
	})
}
