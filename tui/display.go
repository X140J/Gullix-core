package tui

import (
	"fmt"
	"strings"

	pb "core/core_grpc"

	"github.com/paularlott/cli/tui"
)

func formatConnectionList(infos []*pb.InfoDTO) string {
	var b strings.Builder
	valid := make([]*pb.InfoDTO, 0, len(infos))
	for _, info := range infos {
		if info != nil {
			valid = append(valid, info)
		}
	}
	fmt.Fprintf(&b, "连接节点 (%d)\n", len(valid))
	if len(valid) == 0 {
		b.WriteString("\n  暂无已连接节点")
		return b.String()
	}

	b.WriteString("\n状态  名称\n地址  转发\n")
	for _, info := range valid {
		state, marker := connectionDisplayState(info.Status)
		fmt.Fprintf(&b, "%s %-4s %s\n", marker, state, info.Name)
		fmt.Fprintf(&b, "  %s · %d\n", info.Addr, info.ForwardNum)
	}
	return b.String()
}

func connectionDisplayState(status string) (string, string) {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "connected", "connect", "online", "alive", "正常", "在线":
		return "在线", "●"
	case "connecting", "pending", "连接中":
		return "连接中", "◐"
	case "failed", "error", "离线", "offline", "disconnected":
		return "离线", "○"
	default:
		if status == "" {
			return "未知", "?"
		}
		return status, "·"
	}
}

func formatForwardEvent(action string, forward *pb.ForwardDTO) string {
	if forward == nil {
		return fmt.Sprintf("转发%s · 数据为空", action)
	}
	proto := strings.ToUpper(strings.TrimSpace(forward.Proto))
	if proto == "" {
		proto = "未知协议"
	}
	target := strings.TrimSpace(forward.TargetName)
	if target == "" {
		target = "本机"
	}
	return fmt.Sprintf("转发%s · %s · %s · %s -> %s · 目标 %s",
		action, forward.Name, proto, forward.LAddr, forward.RAddr, target)
}

func formatCoreMessage(level int32, message string) string {
	label := "信息"
	switch {
	case level >= 3:
		label = "错误"
	case level == 2:
		label = "警告"
	case level == 1:
		label = "提示"
	}
	return fmt.Sprintf("核心%s · %s", label, message)
}

func formatStatusValue(alive bool) string {
	if alive {
		return tui.Styled(tui.Color(0x7EC87A), "在线")
	}
	return tui.Styled(tui.Color(0xFF4500), "离线")
}
