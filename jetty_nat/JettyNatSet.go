package JettyNat

import "time"

func (info *Info) SetName(name string) {
	info.mu.Lock()
	info.Name = name
	info.Status = "Online"
	info.mu.Unlock()

}

// GetStatus 并发安全地读取连接状态。
// 注意：状态由 info.mu 保护，任何读取都必须走这里，
// 不能用 m.mu 去读（两把锁保护同一字段会直接产生数据竞争）。
func (info *Info) GetStatus() string {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.Status
}

// GetForward 并发安全地获取一条转发任务
func (info *Info) GetForward(name string) (*Forward, bool) {
	info.mu.Lock()
	defer info.mu.Unlock()
	f, ok := info.Forwards[name]
	return f, ok
}

// HasForward 并发安全地判断是否已存在同名转发
func (info *Info) HasForward(name string) bool {
	_, ok := info.GetForward(name)
	return ok
}

// snapshotForwards 并发安全地复制当前所有转发任务，供遍历/排序使用
func (info *Info) snapshotForwards() []*Forward {
	info.mu.Lock()
	defer info.mu.Unlock()
	out := make([]*Forward, 0, len(info.Forwards))
	for _, f := range info.Forwards {
		out = append(out, f)
	}
	return out
}

// GetMaster 并发安全地读取上级节点
func (info *Info) GetMaster() *Info {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.master
}

// SetMaster 并发安全地设置上级节点
func (info *Info) SetMaster(m *Info) {
	info.mu.Lock()
	info.master = m
	info.mu.Unlock()
}

// SetActiveTimeSinceConnect 记录本次连接已保持的时长（内部加锁读取 connectTime）
func (info *Info) SetActiveTimeSinceConnect() {
	info.mu.Lock()
	info.activeTime = time.Since(info.connectTime)
	info.mu.Unlock()
}
