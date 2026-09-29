package tui

import (
	"context"
	"core/core_grpc"
	"core/logger"
	"fmt"
	"io"
	"sync"

	"github.com/paularlott/cli/tui"
)

type tuiMessage struct {
	role    tui.MessageRole
	content string
}

type subscriber struct {
	NewConnectCh    chan *core_grpc.InfoDTO
	NewDisconnectCh chan *core_grpc.InfoDTO
	NewForwardCh    chan *core_grpc.ForwardDTO
	NewDisForwardCh chan *core_grpc.ForwardDTO
}

func subscriberBroker(client core_grpc.CoreEngineClient, ctx context.Context, wg *sync.WaitGroup) *subscriber {
	var (
		NewConnectCh    chan *core_grpc.InfoDTO
		NewDisconnectCh chan *core_grpc.InfoDTO
		NewForwardCh    chan *core_grpc.ForwardDTO
		NewDisForwardCh chan *core_grpc.ForwardDTO
	)
	sub := &subscriber{
		NewConnectCh:    NewConnectCh,
		NewDisconnectCh: NewDisconnectCh,
		NewForwardCh:    NewForwardCh,
		NewDisForwardCh: NewDisForwardCh,
	}

	connStream, err := client.SubscribeConnect(ctx, nil)
	if err != nil {
		logger.Sugar.Warnf("grpc订阅连接错误信息: %s", err)
		return nil
	}
	forwardStream, err := client.SubscribeForward(ctx, nil)
	if err != nil {
		logger.Sugar.Warnf("grpc订阅连接错误信息: %s", err)
		return nil
	}

	go func() {
		for {
			recv, err := connStream.Recv()
			if err == io.EOF {
				logger.Sugar.Warnf("grpc订阅连接已关闭")
				return
			}
			if err != nil {
				logger.Sugar.Warnf("grpc订阅连接错误信息: %s", err)
				return
			}
			if recv.IsConnect {
				NewConnectCh <- recv.Info
			} else {
				NewDisconnectCh <- recv.Info
			}
		}
	}()

	go func() {
		for {
			recv, err := forwardStream.Recv()
			if err == io.EOF {
				logger.Sugar.Warnf("grpc订阅连接已关闭")
				return
			}
			if err != nil {
				logger.Sugar.Warnf("grpc订阅连接错误信息: %s", err)
				return
			}
			if recv.IsStart {
				NewForwardCh <- recv.Forward
			} else {
				NewDisForwardCh <- recv.Forward
			}
		}
	}()

	wg.Go(func() {
		<-ctx.Done()
		//todo:清理stream
		logger.Sugar.Infoln("消息订阅已退出")
	})

	return sub
}

// StartEventForwarder 启动一个 goroutine，将 JettyNat 事件转发到 TUI 消息通道
func StartEventForwarder(ctx context.Context, wg *sync.WaitGroup, t *tui.TUI, sub *subscriber, ref func()) {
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
				msgCh <- tuiMessage{tui.RoleSystem, fmt.Sprintf("NewForward: %s ,Proto: %s,Addr: %s -> %s,Target: %s", n.Name, n.Proto, n.LAddr, n.RAddr, n.TargetName)}
				ref()
			case n, ok := <-sub.NewDisForwardCh:
				if !ok {
					return
				}
				msgCh <- tuiMessage{tui.RoleSystem, fmt.Sprintf("DisForward: %s ,Proto: %s,Addr: %s -> %s,Target: %s", n.Name, n.Proto, n.LAddr, n.RAddr, n.TargetName)}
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
