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
