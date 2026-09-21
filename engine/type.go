package engine

import (
	"encoding/json"
)

// EngineRequest 是所有系统发给内核的标准指令格式
type EngineRequest struct {
	Action  string          `json:"action"`  // 要执行的动作，如 "SetNewForward"
	Payload json.RawMessage `json:"payload"` // 动作所需的参数，用 RawMessage 方便后续动态解析
}

// EngineResponse 是内核返回给外部系统的标准格式
type EngineResponse struct {
	Success bool   `json:"success"` // 是否成功
	Message string `json:"message"` // 错误信息或成功提示
	Data    any    `json:"data"`    // 返回的核心数据 (如连接列表)
}
