package engine

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"

	JettyNat "core/jetty_nat"
	"core/logger"
)

// Event 是推送给外部的标准事件结构体
type Event struct {
	Type string `json:"type"` // 事件类型，如 "NewConnection", "NodeOffline"
	Data any    `json:"data"` // 事件附带的数据
}

var (
	// subscribers 存放所有正在监听事件的客户端通道
	subscribers   = make(map[chan Event]bool)
	subscribersMu sync.RWMutex
)

// Publish 发送一个事件到广播中心 (供内核调用)
func Publish(eventType string, data any) {
	e := Event{Type: eventType, Data: data}

	subscribersMu.RLock()
	defer subscribersMu.RUnlock()

	if eventType != "CurrentSpeed" {
		logger.Sugar.Infoln("Publish:", eventType, "data:", data)
	}

	for clientCh := range subscribers {
		select {
		case clientCh <- e:
		default:
		}
	}
}

// EventStreamHandler 处理外部系统的订阅请求 (SSE)
func EventStreamHandler(w http.ResponseWriter, r *http.Request) {
	// 1. 设置 SSE 必备的 HTTP 响应头
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*") // 允许跨域

	// 🌟 拦截门神：验证 Header
	if !checkAuth(r) {
		logger.Sugar.Warnf("非法 API 调用尝试，IP: %s", r.RemoteAddr)
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte(`{"success":false,"message":"身份验证失败：无效的通信密钥"}`))
		return
	}

	if CoreManager == nil {
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte(`{"success":false,"message":"核心状态不可用"}`))
		return
	}

	// 确保服务器支持 Flush (实时推流)
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	// 2. 为当前连接创建一个专属的事件接收通道
	clientCh := make(chan Event, 100)

	subscribersMu.Lock()
	subscribers[clientCh] = true
	subscribersMu.Unlock()

	// 3. 客户端断开连接时的清理工作
	defer func() {
		subscribersMu.Lock()
		delete(subscribers, clientCh)
		subscribersMu.Unlock()
		close(clientCh)
	}()

	// 4. 保持连接并无限循环推送
	for {
		select {
		case e := <-clientCh:
			payload, _ := json.Marshal(e)
			fmt.Fprintf(w, "data: %s\n\n", payload)

			flusher.Flush()

		case <-r.Context().Done():
			return
		}
	}
}

func mountPublish() {
	NewConnectCh := JettyNat.NewConnectCh.Subscribe()
	NewDisConnectCh := JettyNat.NewDisconnectCh.Subscribe()
	NewForwardCh := JettyNat.NewForwardCh.Subscribe()
	NewDisForwardCh := JettyNat.NewDisForwardCh.Subscribe()
	NewSpeedCh := JettyNat.CurrentSpeedCh.Subscribe()
	defer func() {
		JettyNat.NewConnectCh.Unsubscribe(NewConnectCh)
		JettyNat.NewDisconnectCh.Unsubscribe(NewDisConnectCh)
		JettyNat.NewForwardCh.Unsubscribe(NewForwardCh)
		JettyNat.NewDisForwardCh.Unsubscribe(NewDisForwardCh)
		JettyNat.CurrentSpeedCh.Unsubscribe(NewSpeedCh)
	}()

	for {
		select {
		case info := <-NewConnectCh:
			Publish("Connect", map[string]any{
				"name": info.Name,
			})
		case name := <-NewDisConnectCh:
			Publish("DisConnect", map[string]any{
				"name": name,
			})
		case name := <-NewForwardCh:
			Publish("ForwardStart", map[string]any{
				"name": name,
			})
		case name := <-NewDisForwardCh:
			Publish("ForwardStop", map[string]any{
				"name": name,
			})
		case speed := <-NewSpeedCh:
			Publish("CurrentSpeed", map[string]any{
				"up":   speed.CurrentTxSpeed,
				"down": speed.CurrentRxSpeed,
			})
		}
	}
}
