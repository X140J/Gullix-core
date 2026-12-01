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
	network    string
}

type subscriber struct {
	NewConnectCh    chan *core_grpc.InfoDTO
	NewDisconnectCh chan *core_grpc.InfoDTO
	NewForwardCh    chan *core_grpc.ForwardDTO
	NewDisForwardCh chan *core_grpc.ForwardDTO
	NewCoreMsgCh    chan *core_grpc.CoreMsg
	coreStatusCh    chan coreStatus
	cancel          context.CancelFunc
	wg              sync.WaitGroup
}

func subscriberBroker(client core_grpc.CoreEngineClient, ctx context.Context, wg *sync.WaitGroup) *subscriber {
	if ctx == nil {
		ctx = context.Background()
	}
	streamCtx, streamCancel := context.WithCancel(ctx)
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
		cancel:          streamCancel,
	}

	connStream, err := client.SubscribeConnect(streamCtx, nil)
	if err != nil {
		logger.Sugar.Warnf("grpc订阅连接错误信息: %s", err)
		streamCancel()
		return nil
	}
	forwardStream, err := client.SubscribeForward(streamCtx, nil)
	if err != nil {
		logger.Sugar.Warnf("grpc订阅连接错误信息: %s", err)
		streamCancel()
		return nil
	}
	speedStream, err := client.SubscribeCurrentSpeed(streamCtx, nil)
	if err != nil {
		logger.Sugar.Warnf("grpc订阅连接错误信息: %s", err)
		streamCancel()
		return nil
	}
	coreMsgStream, err := client.SubscribeCoreMsg(streamCtx, nil)
	if err != nil {
		logger.Sugar.Warnf("grpc订阅连接错误信息: %s", err)
		streamCancel()
		return nil
	}

	sub.wg.Add(4)
	go func() {
		defer sub.wg.Done()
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
			if recv == nil {
				logger.Sugar.Warn("核心消息订阅返回空消息")
				continue
			}
			if !sendWithContext(streamCtx, NewCoreMsgCh, recv) {
				return
			}
		}
	}()

	go func() {
		defer sub.wg.Done()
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
			if recv == nil || recv.Info == nil {
				logger.Sugar.Warn("Connect subscription returned empty data")
				continue
			}
			if recv.IsConnect {
				if !sendWithContext(streamCtx, NewConnectCh, recv.Info) {
					return
				}
			} else {
				if !sendWithContext(streamCtx, NewDisconnectCh, recv.Info) {
					return
				}
			}
		}
	}()

	go func() {
		defer sub.wg.Done()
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
			if recv == nil || recv.Forward == nil {
				logger.Sugar.Warn("Forward subscription returned empty data")
				continue
			}
			if recv.IsStart {
				if !sendWithContext(streamCtx, NewForwardCh, recv.Forward) {
					return
				}
			} else {
				if !sendWithContext(streamCtx, NewDisForwardCh, recv.Forward) {
					return
				}
			}
		}
	}()

	go func() {
		defer sub.wg.Done()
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
			info, err := client.GetViewInfo(streamCtx, nil)
			if err != nil {
				logger.Sugar.Warnf("grpc订阅连接错误信息: %s", err)
				if streamCtx.Err() != nil {
					return
				}
				continue
			}
			if recv == nil {
				logger.Sugar.Warn("Speed subscription returned empty data")
				continue
			}
			if info == nil {
				logger.Sugar.Warn("Core status query returned empty data")
				continue
			}
			if !sendWithContext(streamCtx, coreStatusCh, coreStatus{
				alive:      true,
				connectNum: info.ConnectionNum,
				forwardNum: info.OnForwardNum,
				speed:      currentSpeed{recv.Up, recv.Down},
				network:    info.Network,
			}) {
				return
			}
		}
	}()

	return sub
}

func sendWithContext[T any](ctx context.Context, ch chan<- T, value T) bool {
	select {
	case ch <- value:
		return true
	case <-ctx.Done():
		return false
	}
}

func (s *subscriber) Stop() {
	if s != nil && s.cancel != nil {
		s.cancel()
	}
}

func (s *subscriber) Wait() {
	if s != nil {
		s.wg.Wait()
	}
}

// StartEventForwarder 启动一个 goroutine，将 JettyNat 事件转发到 TUI 消息通道
func StartEventForwarder(ctx context.Context, wg *sync.WaitGroup, t *tui.TUI, sub *subscriber, ref func(), refs func(s string), gate *uiGate) <-chan struct{} {
	done := make(chan struct{})
	if sub == nil {
		close(done)
		return done
	}
	msgCh := make(chan tuiMessage, 100) // 带缓冲的消息通道
	var eventWG sync.WaitGroup
	eventWG.Add(2)
	go func() {
		defer eventWG.Done()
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
				if n == nil {
					continue
				}
				if !sendWithContext(ctx, msgCh, tuiMessage{tui.RoleSystem, fmt.Sprintf("Connected · %s · %s", n.Name, n.Addr)}) {
					return
				}
				ref()
			case n, ok := <-sub.NewDisconnectCh:
				if !ok {
					return
				}
				if n == nil {
					continue
				}
				if !sendWithContext(ctx, msgCh, tuiMessage{tui.RoleSystem, fmt.Sprintf("Disconnected · %s", n.Name)}) {
					return
				}
				ref()
			case n, ok := <-sub.NewForwardCh:
				if !ok {
					return
				}
				if !sendWithContext(ctx, msgCh, tuiMessage{tui.RoleSystem, formatForwardEvent("Started", n)}) {
					return
				}
				ref()
			case n, ok := <-sub.NewDisForwardCh:
				if !ok {
					return
				}
				if !sendWithContext(ctx, msgCh, tuiMessage{tui.RoleSystem, formatForwardEvent("Stopped", n)}) {
					return
				}
				ref()
			case n, ok := <-sub.coreStatusCh:
				if !ok {
					return
				}
				n.alive = true
				refs(MashStatusPanel(n))
				// Fetch current peer delays through the existing coalesced refresh.
				ref()
			case n, ok := <-sub.NewCoreMsgCh:
				if !ok {
					return
				}
				if n == nil {
					continue
				}
				if !sendWithContext(ctx, msgCh, tuiMessage{tui.RoleSystem, formatCoreMessage(n.Level, n.Message)}) {
					return
				}
				ref()

			}
		}
	}()

	go func() {
		defer eventWG.Done()
		for {
			select {
			case <-ctx.Done():
				logger.Sugar.Infoln("CLI 消息通道已停止")
				return
			case msg, ok := <-msgCh:
				if !ok {
					return
				}
				if gate != nil {
					gate.do(ctx, func() {
						t.AddMessage(msg.role, msg.content)
					})
				} else if ctx.Err() == nil {
					t.AddMessage(msg.role, msg.content)
				}
			}
		}
	}()

	go func() {
		eventWG.Wait()
		close(done)
	}()
	if wg != nil {
		wg.Go(func() {
			<-done
		})
	}
	return done
}
