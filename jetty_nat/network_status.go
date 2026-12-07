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
	"fmt"
	"time"
)

// NetworkDiagnosticDTO returns a fresh protobuf snapshot, safe for concurrent readers.
func (m *NatInfoManager) NetworkDiagnosticDTO() *core_grpc.NetworkDiagnosticDTO {
	result := m.GetNetworkDiagnostic()
	checkedAt := ""
	if !result.CheckedAt.IsZero() {
		checkedAt = result.CheckedAt.UTC().Format(time.RFC3339)
	}
	return &core_grpc.NetworkDiagnosticDTO{
		State: result.State, Reachable: result.Reachable, MappedAddr: result.MappedAddr,
		Mapping: result.Mapping, Filtering: result.Filtering, Server: result.Server,
		CheckedAt: checkedAt, Detail: result.Detail, Scope: "ipv4_diagnostic_socket",
	}
}

func (n NetworkDiagnostic) Summary() string {
	switch n.State {
	case "":
		return "Unknown"
	case "checking":
		return "Checking..."
	case "disabled":
		return "Disabled"
	}
	if !n.Reachable {
		return "STUN unavailable (NAT unknown)"
	}
	if n.State != "complete" {
		return fmt.Sprintf("STUN reachable · %s\nNAT: incomplete\nMapping: %s\nFiltering: %s\nDiagnostic socket", n.MappedAddr, networkBehaviorLabel(n.Mapping), networkBehaviorLabel(n.Filtering))
	}
	return fmt.Sprintf("IPv4 · %s\nMapping: %s\nFiltering: %s\nDiagnostic socket · observed", n.MappedAddr, networkBehaviorLabel(n.Mapping), networkBehaviorLabel(n.Filtering))
}

func networkBehaviorLabel(value string) string {
	switch value {
	case "endpoint_independent":
		return "Endpoint-independent"
	case "address_dependent":
		return "Address-dependent"
	case "address_and_port_dependent":
		return "Address-and-port-dependent"
	default:
		return "Unknown"
	}
}

func (m *NatInfoManager) startNetworkDiagnostics(config NetworkConfig) {
	if config.Disabled {
		m.setNetworkDiagnostic(NetworkDiagnostic{State: "disabled", Mapping: "unknown", Filtering: "unknown"})
		return
	}
	server := config.Server
	if server == "" {
		server = DefaultSTUNServer
	}
	m.setNetworkDiagnostic(NetworkDiagnostic{State: "checking", Server: server, Mapping: "unknown", Filtering: "unknown"})
	go func() {
		ticker := time.NewTicker(10 * time.Minute)
		defer ticker.Stop()
		for {
			result, _ := DetectNetwork(m.ctx, server)
			if m.ctx.Err() != nil {
				return
			}
			m.setNetworkDiagnostic(result)
			select {
			case <-m.ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

// RefreshNetworkDiagnostic allows a Go caller to explicitly remeasure after a
// network change. DetectNetwork owns its sockets; cancellation releases them.
func (m *NatInfoManager) RefreshNetworkDiagnostic(ctx context.Context, server string) (NetworkDiagnostic, error) {
	if server == "" {
		server = DefaultSTUNServer
	}
	result, err := DetectNetwork(ctx, server)
	if ctx == nil || ctx.Err() == nil {
		m.setNetworkDiagnostic(result)
	}
	return result, err
}
