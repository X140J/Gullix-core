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
	fmt.Fprintf(&b, "Connections (%d)\n", len(valid))
	if len(valid) == 0 {
		b.WriteString("\n  No connected nodes")
		return b.String()
	}

	b.WriteString("\nStatus  Name\nAddress  Forwards\n")
	for _, info := range valid {
		state, marker := connectionDisplayState(info.Status)
		fmt.Fprintf(&b, "%s %-10s %s\n", marker, state, info.Name)
		fmt.Fprintf(&b, "  %s · %d\n", info.Addr, info.ForwardNum)
		delay := info.GetDelay()
		if delay == "" {
			delay = "--"
		}
		fmt.Fprintf(&b, "  Delay  %s\n", delay)
	}
	return b.String()
}

func connectionDisplayState(status string) (string, string) {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "connected", "connect", "online", "alive", "正常", "在线":
		return "Online", "●"
	case "connecting", "pending", "连接中":
		return "Connecting", "◐"
	case "failed", "error", "离线", "offline", "disconnected":
		return "Offline", "○"
	default:
		if status == "" {
			return "Unknown", "?"
		}
		return status, "·"
	}
}

func formatForwardEvent(action string, forward *pb.ForwardDTO) string {
	if forward == nil {
		return fmt.Sprintf("Forward %s · no data", action)
	}
	proto := strings.ToUpper(strings.TrimSpace(forward.Proto))
	if proto == "" {
		proto = "Unknown protocol"
	}
	target := strings.TrimSpace(forward.TargetName)
	if target == "" {
		target = "Local host"
	}
	return fmt.Sprintf("Forward %s · %s · %s · %s -> %s · Target %s",
		action, forward.Name, proto, forward.LAddr, forward.RAddr, target)
}

func formatCoreMessage(level int32, message string) string {
	label := "Info"
	switch {
	case level >= 3:
		label = "Error"
	case level == 2:
		label = "Warning"
	case level == 1:
		label = "Notice"
	}
	return fmt.Sprintf("Core %s · %s", label, message)
}

func formatStatusValue(alive bool) string {
	if alive {
		return tui.Styled(tui.Color(0x7EC87A), "Online")
	}
	return tui.Styled(tui.Color(0xFF4500), "Offline")
}

func formatNetworkStatus(network string) string {
	if strings.TrimSpace(network) == "" {
		return "Checking..."
	}
	return network
}
