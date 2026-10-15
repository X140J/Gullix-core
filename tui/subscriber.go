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

type currentSpeed struct {
	Up   uint64
	Down uint64
}

type coreStatus struct {
	alive      bool
	connectNum int32
	forwardNum int32
	speed      currentSpeed
}

type subscriber struct {
	NewConnectCh    chan *core_grpc.InfoDTO
	NewDisconnectCh chan *core_grpc.InfoDTO
	NewForwardCh    chan *core_grpc.ForwardDTO
	NewDisForwardCh chan *core_grpc.ForwardDTO
	NewCoreMsgCh    chan *core_grpc.CoreMsg
	coreStatusCh    chan coreStatus
}

func subscriberBroker(client core_grpc.CoreEngineClient, ctx context.Context, wg *sync.WaitGroup) *subscriber {
	var (
		NewConnectCh    chan *core_grpc.InfoDTO
		NewDisconnectCh chan *core_grpc.InfoDTO
		NewForwardCh    chan *core_grpc.ForwardDTO
		NewDisForwardCh chan *core_grpc.ForwardDTO
		NewCoreMsgCh    chan *core_grpc.CoreMsg
		coreStatusCh    chan coreStatus
	)
	NewConnectCh = make(chan *core_grpc.InfoDTO, 64)
	NewDisconnectCh = make(chan *core_grpc.InfoDTO, 64)
	NewForwardCh = make(chan *core_grpc.ForwardDTO, 64)
	NewDisForwardCh = make(chan *core_grpc.ForwardDTO, 64)
	NewCoreMsgCh = make(chan *core_grpc.CoreMsg, 64)
	coreStatusCh = make(chan coreStatus, 64)
	sub := &subscriber{
		NewConnectCh:    NewConnectCh,
		NewDisconnectCh: NewDisconnectCh,
		NewForwardCh:    NewForwardCh,
		NewDisForwardCh: NewDisForwardCh,
		NewCoreMsgCh:    NewCoreMsgCh,
		coreStatusCh:    coreStatusCh,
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
	speedStream, err := client.SubscribeCurrentSpeed(ctx, nil)
	if err != nil {
		logger.Sugar.Warnf("grpc订阅连接错误信息: %s", err)
		return nil
	}
	coreMsgStream, err := client.SubscribeCoreMsg(ctx, nil)
	if err != nil {
		logger.Sugar.Warnf("grpc订阅连接错误信息: %s", err)
		return nil
	}

	go func() {
		for {
			recv, err := coreMsgStream.Recv()
			if err == io.EOF {
				logger.Sugar.Warnf("grpc订阅连接已关闭")
				return
			}
			if err != nil {
				logger.Sugar.Warnf("grpc订阅连接错误信息: %s", err)
				return
			}
			NewCoreMsgCh <- recv
		}
	}()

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

	go func() {
		for {
			recv, err := speedStream.Recv()
			if err == io.EOF {
				logger.Sugar.Warnf("grpc订阅连接已关闭")
				return
			}
			if err != nil {
				logger.Sugar.Warnf("grpc订阅连接错误信息: %s", err)
				return
			}
			info, err := client.GetViewInfo(ctx, nil)
			if err != nil {
				logger.Sugar.Warnf("grpc订阅连接错误信息: %s", err)
				return
			}
			coreStatusCh <- coreStatus{
				alive:      true,
				connectNum: info.ConnectionNum,
				forwardNum: info.OnForwardNum,
				speed:      currentSpeed{recv.Up, recv.Down},
			}
		}
	}()

	wg.Go(func() {
		<-ctx.Done()
		logger.Sugar.Infoln("消息订阅已退出")
	})

	return sub
}

// StartEventForwarder 启动一个 goroutine，将 JettyNat 事件转发到 TUI 消息通道
func StartEventForwarder(ctx context.Context, wg *sync.WaitGroup, t *tui.TUI, sub *subscriber, ref func(), refs func(s string)) {
	if sub == nil {
		return
	}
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
			case n, ok := <-sub.coreStatusCh:
				if !ok {
					return
				}
				n.alive = true
				refs(MashStatusPanel(n))
			case n, ok := <-sub.NewCoreMsgCh:
				if !ok {
					return
				}
				msgCh <- tuiMessage{tui.RoleSystem, fmt.Sprintf("核心信息:%s", n.Message)}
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
