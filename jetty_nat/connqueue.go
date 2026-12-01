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
	"context"
	"core/core_grpc"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrBlocked      = errors.New("connqueue: id blocked")
	ErrClosed       = errors.New("connqueue: queue closed")
	ErrQueueTimeout = errors.New("connqueue: queue wait timeout")
	ErrExecTimeout  = errors.New("connqueue: exec timeout")
)

// Payload 是一次需要外部裁决的事件（节点身份授权 或 转发连接授权）。
// Conn 仅转发连接授权时非 nil；节点身份授权时为 nil。
type Payload struct {
	ID         string            // 路由与拉黑 key：身份授权=公钥；转发=连接标识
	RemoteAddr string            // 对端地址，用于展示
	Meta       map[string]string // 附加信息（公钥、名称等）
	Conn       net.Conn          // 转发连接授权时携带真实连接
}

// Verdict 是裁决结果。Write 表示"放行并持久化"（身份授权=写白名单）。
type Verdict struct {
	Allow  bool
	Write  bool
	Reason string
}

// Judge 把事件送到下游（gRPC），返回裁决结果。
// ctx 会因以下原因被取消：执行超时、ID 被 Block、队列 Close、调用方 ctx 取消。
// 内部务必把 ctx 透传给 grpc 调用，否则超时/屏蔽无法打断 RPC。
type Judge func(ctx context.Context, p Payload) (Verdict, error)

type Options struct {
	Workers     int           // 对下游 gRPC 的最大并发
	QueueSize   int           // 缓冲队列长度
	WaitTimeout time.Duration // 排队超时（含等 channel 空位 + 等 worker）；<=0 不限
	ExecTimeout time.Duration // gRPC 调用超时；<=0 不限
}

func (o *Options) setDefaults() {
	if o.Workers <= 0 {
		o.Workers = 32
	}
	if o.QueueSize <= 0 {
		o.QueueSize = 4096
	}
	if o.WaitTimeout == 0 {
		o.WaitTimeout = 3 * time.Second
	}
	if o.ExecTimeout == 0 {
		o.ExecTimeout = 2 * time.Second
	}
}

type result struct {
	verdict Verdict
	err     error
}

type task struct {
	payload   Payload
	ctx       context.Context // 任务有效性：Block / Close / 调用方取消都会触发
	cancel    context.CancelFunc
	waitUntil time.Time   // 排队截止；零值表示不限
	res       chan result // 缓冲 1
	once      sync.Once   // 保证只有一方能写入结果
}

func (t *task) finish(r result) {
	t.once.Do(func() { t.res <- r })
}

type Stats struct {
	Received, Passed, Rejected                           int64
	Blocked, QueueTimeout, ExecTimeout, JudgeErr, Closed int64
}

type ConnQueue struct {
	opts  Options
	judge Judge
	queue chan *task

	mu      sync.Mutex
	blocked map[string]struct{}
	pending map[*task]struct{} // 排队 + 执行中

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	closed int32

	stats Stats
}

func New(judge Judge, opts Options) *ConnQueue {
	opts.setDefaults()
	ctx, cancel := context.WithCancel(context.Background())
	return &ConnQueue{
		opts:    opts,
		judge:   judge,
		queue:   make(chan *task, opts.QueueSize),
		blocked: make(map[string]struct{}),
		pending: make(map[*task]struct{}),
		ctx:     ctx,
		cancel:  cancel,
	}
}

func (q *ConnQueue) Start() {
	for i := 0; i < q.opts.Workers; i++ {
		q.wg.Add(1)
		go q.worker()
	}
}

// Enqueue 提交事件并阻塞等待 gRPC 裁决结果。
// 返回 (verdict, nil)：裁决完成（含拒绝）；调用方根据 verdict.Allow 决定放行与否。
// 返回 (_, err)：超时/屏蔽/关闭/下游错误；调用方应拒绝。
//
// 注意：本方法不会关闭 Payload.Conn，连接归属始终由调用方负责。
func (q *ConnQueue) Enqueue(ctx context.Context, p Payload) (Verdict, error) {
	atomic.AddInt64(&q.stats.Received, 1)
	if atomic.LoadInt32(&q.closed) == 1 {
		return Verdict{}, ErrClosed
	}

	q.mu.Lock()
	if _, ok := q.blocked[p.ID]; ok {
		q.mu.Unlock()
		atomic.AddInt64(&q.stats.Blocked, 1)
		return Verdict{}, ErrBlocked
	}
	taskCtx, taskCancel := context.WithCancel(ctx)
	t := &task{
		payload: p,
		ctx:     taskCtx,
		cancel:  taskCancel,
		res:     make(chan result, 1),
	}
	if q.opts.WaitTimeout > 0 {
		t.waitUntil = time.Now().Add(q.opts.WaitTimeout)
	}
	q.pending[t] = struct{}{}
	q.mu.Unlock()

	// 返回时统一清理：取消任务上下文（打断可能残留的 gRPC），移出 pending
	defer func() {
		taskCancel()
		q.mu.Lock()
		delete(q.pending, t)
		q.mu.Unlock()
	}()

	var waitC <-chan time.Time
	if q.opts.WaitTimeout > 0 {
		timer := time.NewTimer(q.opts.WaitTimeout)
		defer timer.Stop()
		waitC = timer.C
	}

	// 阶段一：入队
	select {
	case q.queue <- t:
	case <-waitC:
		t.finish(result{err: ErrQueueTimeout})
		atomic.AddInt64(&q.stats.QueueTimeout, 1)
		return Verdict{}, ErrQueueTimeout
	case <-ctx.Done():
		t.finish(result{err: ctx.Err()})
		return Verdict{}, ctx.Err()
	case <-q.ctx.Done():
		t.finish(result{err: ErrClosed})
		return Verdict{}, ErrClosed
	}

	// 阶段二：等待结果
	select {
	case r := <-t.res:
		q.tally(r)
		return r.verdict, r.err
	case <-waitC: // 入队成功但 worker 迟迟没取，视同排队超时
		t.finish(result{err: ErrQueueTimeout})
		atomic.AddInt64(&q.stats.QueueTimeout, 1)
		return Verdict{}, ErrQueueTimeout
	case <-ctx.Done():
		t.finish(result{err: ctx.Err()})
		return Verdict{}, ctx.Err()
	}
}

func (q *ConnQueue) tally(r result) {
	switch {
	case errors.Is(r.err, ErrBlocked):
		atomic.AddInt64(&q.stats.Blocked, 1)
	case errors.Is(r.err, ErrQueueTimeout):
		atomic.AddInt64(&q.stats.QueueTimeout, 1)
	case errors.Is(r.err, ErrExecTimeout):
		atomic.AddInt64(&q.stats.ExecTimeout, 1)
	case errors.Is(r.err, ErrClosed):
		atomic.AddInt64(&q.stats.Closed, 1)
	case r.err != nil:
		atomic.AddInt64(&q.stats.JudgeErr, 1)
	case r.verdict.Allow:
		atomic.AddInt64(&q.stats.Passed, 1)
	default:
		atomic.AddInt64(&q.stats.Rejected, 1)
	}
}

func (q *ConnQueue) worker() {
	defer q.wg.Done()
	for {
		select {
		case <-q.ctx.Done():
			return
		case t := <-q.queue:
			q.process(t)
		}
	}
}

func (q *ConnQueue) process(t *task) {
	// 已被 Block / 调用方取消
	if err := t.ctx.Err(); err != nil {
		t.finish(result{err: err})
		return
	}
	// 排队阶段已超时
	if !t.waitUntil.IsZero() && !time.Now().Before(t.waitUntil) {
		t.finish(result{err: ErrQueueTimeout})
		return
	}

	execCtx, cancel := context.WithTimeout(t.ctx, q.opts.ExecTimeout)
	defer cancel()

	verdict, err := q.judge(execCtx, t.payload)
	if err == nil && errors.Is(execCtx.Err(), context.DeadlineExceeded) {
		err = ErrExecTimeout
	}
	t.finish(result{verdict: verdict, err: err})
}

// Block 拉黑 ID：拒绝后续新连接，并立即打断该 ID 所有在途任务
// （排队中的唤醒 Enqueue 返回 ErrBlocked，执行中的取消 gRPC）。
func (q *ConnQueue) Block(id string) int {
	q.mu.Lock()
	q.blocked[id] = struct{}{}
	var victims []*task
	for t := range q.pending {
		if t.payload.ID == id {
			victims = append(victims, t)
		}
	}
	q.mu.Unlock()

	for _, t := range victims {
		t.cancel()
		t.finish(result{err: ErrBlocked})
	}
	return len(victims)
}

func (q *ConnQueue) Unblock(id string) {
	q.mu.Lock()
	delete(q.blocked, id)
	q.mu.Unlock()
}

func (q *ConnQueue) IsBlocked(id string) bool {
	q.mu.Lock()
	_, ok := q.blocked[id]
	q.mu.Unlock()
	return ok
}

func (q *ConnQueue) Stats() Stats {
	return Stats{
		Received:     atomic.LoadInt64(&q.stats.Received),
		Passed:       atomic.LoadInt64(&q.stats.Passed),
		Rejected:     atomic.LoadInt64(&q.stats.Rejected),
		Blocked:      atomic.LoadInt64(&q.stats.Blocked),
		QueueTimeout: atomic.LoadInt64(&q.stats.QueueTimeout),
		ExecTimeout:  atomic.LoadInt64(&q.stats.ExecTimeout),
		JudgeErr:     atomic.LoadInt64(&q.stats.JudgeErr),
		Closed:       atomic.LoadInt64(&q.stats.Closed),
	}
}

func (q *ConnQueue) Close() {
	if !atomic.CompareAndSwapInt32(&q.closed, 0, 1) {
		return
	}
	q.cancel()

	q.mu.Lock()
	tasks := make([]*task, 0, len(q.pending))
	for t := range q.pending {
		tasks = append(tasks, t)
	}
	q.mu.Unlock()
	for _, t := range tasks {
		t.cancel()
		t.finish(result{err: ErrClosed})
	}

	q.wg.Wait()

	// drain 残留：worker 都已退出，channel 里未取的任务统一以 ErrClosed 结束
	for {
		select {
		case t := <-q.queue:
			t.finish(result{err: ErrClosed})
		default:
			return
		}
	}
}

var (
	ErrNoJudge       = errors.New("no online judge client")
	ErrSessionClosed = errors.New("judge session closed")
)

// UserSession 代表一个已连上来的用户端（一个 bidi stream）。
type UserSession struct {
	Id       string
	SendCh   chan *core_grpc.ConnEvent           // 服务端 → 用户端，串行化
	Pending  map[string]chan *core_grpc.Decision // corrID → 等待者
	Pmu      sync.Mutex
	Closed   chan struct{}
	closeOne sync.Once
}

func (s *UserSession) FinishPending() {
	s.Pmu.Lock()
	for k := range s.Pending {
		delete(s.Pending, k)
	}
	s.Pmu.Unlock()
	s.closeOne.Do(func() { close(s.Closed) })
}

// Registry 维护所有在线用户端，负责任务分发。
type Registry struct {
	mu       sync.RWMutex
	sessions map[string]*UserSession
	rr       uint32
}

func NewRegistry() *Registry { return &Registry{sessions: make(map[string]*UserSession)} }

func (r *Registry) Add(s *UserSession) { r.mu.Lock(); r.sessions[s.Id] = s; r.mu.Unlock() }
func (r *Registry) Remove(id string)   { r.mu.Lock(); delete(r.sessions, id); r.mu.Unlock() }

// Pick 按 conn_id 的哈希选择固定的用户端：同一 ID 始终落到同一用户端，
// 方便用户端缓存"已放行 / 已拉黑"等状态。只有一个用户端时退化为直选。
func (r *Registry) Pick(connID string) *UserSession {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.sessions) == 0 {
		return nil
	}
	if len(r.sessions) == 1 {
		for _, s := range r.sessions {
			return s
		}
	}
	var seed uint32 = 2166136261
	for i := 0; i < len(connID); i++ {
		seed = (seed ^ uint32(connID[i])) * 16777619
	}
	idx := int(seed % uint32(len(r.sessions)))
	for _, s := range r.sessions {
		if idx == 0 {
			return s
		}
		idx--
	}
	return nil
}
