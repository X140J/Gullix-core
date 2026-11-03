package JettyNat

import (
	"fmt"
	"sync"
	"testing"
)

// 这些用例验证「读写共享 map 必须持锁」。
// 未加锁时 Go 运行时会直接 fatal: concurrent map iteration and map write
// （fatal 无法被 recover 捕获，等于整个核心进程被杀掉），
// 因此必须先跑通这些用例，再讨论功能是否正常。
//
// 运行: go test -run RaceFree ./jetty_nat/

const raceTestWrites = 2000
const raceTestReads = 300

// 配置修改（SetNewForward/DeleteForward）与查询（GetMyForwardServers）必然并发发生，
// 读路径必须加锁。
func TestGetMyForwardServersIsRaceFree(t *testing.T) {
	m := &NatInfoManager{
		ForwardServer: make(map[string]*ForwardServer),
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < raceTestWrites; i++ {
			// 模拟另一条线程上的配置变更
			m.mu.Lock()
			m.ForwardServer[fmt.Sprintf("srv-%d", i)] = &ForwardServer{
				Name:  fmt.Sprintf("srv-%d", i),
				LAddr: "127.0.0.1:8080",
				Proto: "tcp",
			}
			m.mu.Unlock()
		}
	}()

	for i := 0; i < raceTestReads; i++ {
		if got := m.GetMyForwardServers(); len(got) > raceTestWrites {
			t.Fatalf("返回数量异常: %d", len(got))
		}
	}

	wg.Wait()
}

// 同一个 Info 的转发表会被转发协程写入，同时被查询接口遍历，
// 遍历必须持锁复制，不能在 map 上直接迭代。
func TestGetAllOnForWardServersIsRaceFree(t *testing.T) {
	info := &Info{Name: "node-a", Forwards: make(map[string]*Forward)}
	m := &NatInfoManager{
		jetty:         map[string]*Info{"node-a": info},
		ForwardServer: make(map[string]*ForwardServer),
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < raceTestWrites; i++ {
			name := fmt.Sprintf("fwd-%d", i)
			info.mu.Lock()
			info.Forwards[name] = &Forward{Name: name}
			info.mu.Unlock()
		}
	}()

	for i := 0; i < raceTestReads; i++ {
		_ = m.GetAllOnForWardServers()
	}

	wg.Wait()
}

// 连接状态会被心跳协程反复改写，查询接口读取时必须持锁。
func TestGetAllOnlineConnectionsIsRaceFree(t *testing.T) {
	info := &Info{Name: "node-a", Forwards: make(map[string]*Forward)}
	m := &NatInfoManager{jetty: map[string]*Info{"node-a": info}}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < raceTestWrites; i++ {
			info.SetStatus(fmt.Sprintf("Online-%d", i))
		}
	}()

	for i := 0; i < raceTestReads; i++ {
		_ = m.GetAllOnlineConnectionsOrderByName()
		_ = m.GetAllConnectionsOrderByName()
		_, _ = m.GetByName("node-a")
	}

	wg.Wait()
}

// 同一节点的转发任务在并发写入时，HasForward/GetForward 也必须安全。
func TestForwardLookupIsRaceFree(t *testing.T) {
	info := &Info{Name: "node-a", Forwards: make(map[string]*Forward)}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < raceTestWrites; i++ {
			name := fmt.Sprintf("name-%d", i)
			info.mu.Lock()
			info.Forwards[name] = &Forward{Name: name}
			info.mu.Unlock()
		}
	}()

	for i := 0; i < raceTestReads; i++ {
		_ = info.HasForward(fmt.Sprintf("name-%d", i))
		_, _ = info.GetForward(fmt.Sprintf("name-%d", i))
		_ = info.snapshotForwards()
	}

	wg.Wait()
}
