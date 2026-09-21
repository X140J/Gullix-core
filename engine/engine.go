package engine

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"

	JettyNat "core/jetty_nat"
	"core/logger"
)

// ==========================================
// 2. 核心路由管理器
// ==========================================

var CoreManager *JettyNat.NatInfoManager

// HandlerFunc 定义了每个指令的标准处理函数签名
type HandlerFunc func(payload []byte) EngineResponse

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

// InitEngine 挂载核心引擎并注册所有的默认路由
func InitEngine(m *JettyNat.NatInfoManager) {
	CoreManager = m
	mountCoreHandlers()
	go mountPublish()
}

// Dispatch 接收外部传入的 JSON 字节流，查表并分发执行 (供 HTTP API 或外部系统调用)
func Dispatch(reqJSON []byte, r *http.Request) EngineResponse {
	if CoreManager == nil {
		return EngineResponse{Success: false, Message: "核心引擎未启动"}
	}

	var req EngineRequest
	if err := json.Unmarshal(reqJSON, &req); err != nil {
		logger.Sugar.Infof("非法的指令格式 Action:%s,data:%s", req.Action, req.Payload)
		return EngineResponse{Success: false, Message: "非法的指令格式"}
	}

	// 从 map 中查找对应的挂载函数
	routerMu.RLock()
	handler, exists := router[req.Action]
	routerMu.RUnlock()

	if !exists {
		return EngineResponse{Success: false, Message: fmt.Sprintf("未知的操作指令: %s", req.Action)}
	}

	// 找到后直接执行，并把 Payload 传给它
	return handler(req.Payload)
}
