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
	"strings"
	"testing"
	"time"

	pb "core/core_grpc"
	"core/jetty_grpc"
)

func TestTopologyShowsLocalLinksAndRelaySessions(t *testing.T) {
	response := &pb.CoreConnectionMapResponse{
		LocalPubKey: "self", PeerNames: map[string]string{"self": "workstation", "relay": "gateway"},
		Topology: &jetty_grpc.GetConnectionMapRespown{
			Partial: true,
			Map: map[string]*jetty_grpc.List{
				"self": {
					List: []string{"target", "legacy", "relay"}, Relay: map[string]string{"target": "relay"}, RelayedPeers: []string{"legacy"},
				},
				"relay": {RelaySessions: []*jetty_grpc.RelaySession{{
					SourcePubKey: "self", TargetPubKey: "target", SourceForwardId: "source-id", TargetForwardId: "target-id",
				}}},
			},
		},
	}
	text := formatTopology(response, time.Date(2026, 11, 20, 9, 10, 11, 0, time.UTC), "")
	for _, part := range []string{"Node reports 2", "09:10:11", "Partial topology", "workstation", "Direct", "Via gateway", "Via unknown relay", "Transit sessions 1", "→ target", "source-id", "target-id"} {
		if !strings.Contains(text, part) {
			t.Errorf("missing %q in\n%s", part, text)
		}
	}
	if strings.Index(text, "◆ workstation") > strings.Index(text, "◇ gateway") {
		t.Errorf("local node should appear first:\n%s", text)
	}
}

func TestTopologyKeepsSnapshotMarkedStaleAfterRefreshError(t *testing.T) {
	response := &pb.CoreConnectionMapResponse{
		LocalPubKey: "self", Topology: &jetty_grpc.GetConnectionMapRespown{Map: map[string]*jetty_grpc.List{"self": {}}},
	}
	text := formatTopology(response, time.Date(2026, 11, 20, 9, 10, 11, 0, time.UTC), "Core unavailable")
	for _, part := range []string{"Stale snapshot", "Core unavailable", "09:10:11", "No online peers"} {
		if !strings.Contains(text, part) {
			t.Errorf("missing %q in\n%s", part, text)
		}
	}
}
