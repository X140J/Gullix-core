package JettyNat

import (
	"encoding/json"
	"net"
	"os"
	"strconv"
)

func loadForwardRules(path string) (map[string]*ForwardServer, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, &ConfigError{Code: "CONFIG_READ", Path: path, Field: "ForwardConfig.ForwardPath", Message: "转发规则无法读取；请先初始化或恢复规则文件", Cause: err}
	}
	rules := make(map[string]*ForwardServer)
	if len(data) == 0 {
		return rules, nil
	}
	if err := json.Unmarshal(data, &rules); err != nil || rules == nil {
		return nil, &ConfigError{Code: "CONFIG_PARSE", Path: path, Field: "ForwardConfig.ForwardPath", Message: "转发规则必须是 JSON 对象"}
	}
	if len(rules) > MaxForward {
		return nil, &ConfigError{Code: "CONFIG_INVALID", Path: path, Field: "ForwardConfig.ForwardPath", Message: "转发规则数量超出限制"}
	}
	for name, rule := range rules {
		if name == "" || rule == nil || !IsValidIPPort(rule.LAddr) || (rule.Proto != "tcp" && rule.Proto != "udp") {
			return nil, &ConfigError{Code: "CONFIG_INVALID", Path: path, Field: "ForwardConfig.ForwardPath", Message: "转发规则包含空项、非法地址或不支持的协议"}
		}
	}
	return rules, nil
}

func IsValidIPPort(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}

	// 检查IP
	if net.ParseIP(host) == nil {
		return false
	}

	// 检查端口
	p, err := strconv.Atoi(port)
	if err != nil || p < 1 || p > 65535 {
		return false
	}

	return true
}
