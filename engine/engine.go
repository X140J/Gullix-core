package engine

import (
	"sync"
)

// HandlerFunc 定义了每个指令的标准处理函数签名
type HandlerFunc func(payload []byte) Response

var (
	router   = make(map[string]HandlerFunc) // 指令路由表
	routerMu sync.RWMutex                   // 读写锁，保证并发注册/查询路由时的安全
)

// Register 将一个 Action 和它对应的处理函数挂载到路由表中
func Register(action string, handler HandlerFunc) {
	routerMu.Lock()
	defer routerMu.Unlock()
	router[action] = handler
}
