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

package JettyNat

import (
	"log"
	"sync"
	"sync/atomic"
	"time"
)

// Pending 管理channel的线程map
var Pending sync.Map // map[uint64]chan []byte

var pendingID uint64

func NextID() uint64 {
	return atomic.AddUint64(&pendingID, 1)
}

var StreamID uint64

// ==========================================
// 🚀 弹性无限缓冲订阅者 (核心缓冲引擎)
// ==========================================
type subscriber[T any] struct {
	Out    chan T     // 暴露给外部消费者的只读通道
	queue  []T        // 内部可以无限扩容的缓冲切片
	mu     sync.Mutex // 保护切片的锁
	cond   *sync.Cond // 唤醒调度器
	closed bool       // 订阅者状态
}

func newSubscriber[T any]() *subscriber[T] {
	s := &subscriber[T]{
		Out: make(chan T, 100), // 给外部消费者的缓冲
	}
	s.cond = sync.NewCond(&s.mu)

	// 启动该订阅者专属的“缓冲消化”后台协程
	go s.run()
	return s
}

// 供 Broker 极速写入数据，绝不阻塞
func (s *subscriber[T]) push(msg T) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.queue = append(s.queue, msg) // 切片自动弹性扩容
	s.cond.Signal()                // 唤醒后台协程处理
	s.mu.Unlock()
}

// 后台协程：负责将无限队列里的数据，平滑地泵入真实的 Channel
func (s *subscriber[T]) run() {
	defer close(s.Out)

	for {
		s.mu.Lock()
		// 如果队列为空，且没有关闭，就挂起等待
		for len(s.queue) == 0 && !s.closed {
			s.cond.Wait()
		}

		if s.closed {
			s.mu.Unlock()
			return
		}

		// 弹出队列首个元素
		msg := s.queue[0]
		var zero T
		s.queue[0] = zero // 清除引用，帮助 Go 的垃圾回收 (GC)
		s.queue = s.queue[1:]
		s.mu.Unlock()

		// 推送给外部消费者。
		// 如果外部 UI 卡住了，这行代码会阻塞，但这只会暂停 run() 协程，
		// 完全不会影响核心引擎调用 push() 继续往切片里堆积数据！
		s.Out <- msg
	}
}

// Broker 是一个泛型事件广播器
type Broker[T any] struct {
	mu          sync.RWMutex
	subscribers map[chan T]*subscriber[T] // 映射关系改为 Channel -> 缓冲包装器
}

// NewBroker 创建一个新的广播器
func NewBroker[T any]() *Broker[T] {
	return &Broker[T]{
		subscribers: make(map[chan T]*subscriber[T]),
	}
}

// Subscribe 订阅事件，返回一个专属的 channel 供调用者监听
func (b *Broker[T]) Subscribe() chan T {
	b.mu.Lock()
	defer b.mu.Unlock()

	// 创建一个带有弹性缓冲的订阅者
	sub := newSubscriber[T]()
	b.subscribers[sub.Out] = sub
	return sub.Out
}

// Unsubscribe 取消订阅并优雅清理内存
func (b *Broker[T]) Unsubscribe(ch chan T) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if sub, ok := b.subscribers[ch]; ok {
		sub.mu.Lock()
		sub.closed = true
		sub.cond.Broadcast() // 唤醒并强制退出内部协程
		sub.mu.Unlock()

		delete(b.subscribers, ch)
	}
}

// Publish 广播事件给所有订阅者 (无锁化写入设计，极致性能)
func (b *Broker[T]) Publish(msg T) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for _, sub := range b.subscribers {
		// 直接调用订阅者的内部推送逻辑，瞬间完成，永不堵塞核心引擎
		sub.push(msg)
	}
}

// 原来的单通道变成了广播中心
var (
	NewConnectCh    = NewBroker[*Info]()
	NewDisconnectCh = NewBroker[*Info]()
	NewForwardCh    = NewBroker[*Forward]()
	NewDisForwardCh = NewBroker[*Forward]()
	NewWarnCh       = NewBroker[error]()
	CurrentSpeedCh  = NewBroker[CurrentSpeed]()
	ConfigReLoadCh  = NewBroker[*AppConfig]()
)

func SendNewConnectCh(info *Info) {
	NewConnectCh.Publish(info)
}

func SendNewDisconnectCh(info *Info) {
	NewDisconnectCh.Publish(info)
}

func SendNewForwardCh(f *Forward) {
	NewForwardCh.Publish(f)
}

func SendNewDisForwardCh(f *Forward) {
	NewDisForwardCh.Publish(f)
}

func SendNewWarnCh(err error) {
	NewWarnCh.Publish(err)
}

// SendBack 通过uint64的id发送回信息
func SendBack(id uint64, msg Msg) {
	ch, ok := Pending.Load(id)
	if !ok {
		log.Println("no pending request for id:", id)
		return
	}

	// 不做断言检查会在类型不符时 panic；不设超时会在接收方离开后永久阻塞
	msgCh, ok := ch.(chan Msg)
	if !ok {
		log.Println("pending request type mismatch for id:", id)
		return
	}

	select {
	case msgCh <- msg:
	case <-time.After(3 * time.Second):
		log.Println("send back timeout, receiver gone for id:", id)
	}
}
