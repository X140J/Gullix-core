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
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"

	pb "core/core_grpc"
	"core/jetty_grpc"

	"github.com/paularlott/cli/tui"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const topologyRefreshInterval = 8 * time.Second

// All view state is protected by the UI gate. One worker owns the RPCs, and
// switching back to Connections cancels the current view's refresh context.
type topologyView struct {
	ctx     context.Context
	client  pb.CoreEngineClient
	panel   *tui.Panel
	gate    *uiGate
	request chan struct{}
	done    chan struct{}
	stop    context.CancelFunc

	active   context.Context
	closeMap context.CancelFunc
	snapshot *pb.CoreConnectionMapResponse
	updated  time.Time
}

func newTopologyView(ctx context.Context, client pb.CoreEngineClient, panel *tui.Panel, gate *uiGate) *topologyView {
	ctx, stop := context.WithCancel(ctx)
	view := &topologyView{ctx: ctx, client: client, panel: panel, gate: gate,
		request: make(chan struct{}, 1), done: make(chan struct{}), stop: stop}
	go view.run()
	return view
}

func (v *topologyView) open() {
	v.gate.do(v.ctx, func() {
		if v.active == nil {
			v.active, v.closeMap = context.WithCancel(v.ctx)
			v.panel.SetTitle("Topology")
			v.panel.SetContent(formatTopology(nil, time.Time{}, ""))
			v.panel.ScrollToBottom()
		}
	})
	select {
	case v.request <- struct{}{}:
	default:
	}
}

func (v *topologyView) showConnections(snapshot func() []*pb.InfoDTO, switchView bool) {
	v.gate.do(v.ctx, func() {
		if switchView && v.active != nil {
			v.closeMap()
			v.active, v.closeMap, v.snapshot, v.updated = nil, nil, nil, time.Time{}
			v.panel.SetTitle("Connections")
		}
		if v.active == nil {
			v.panel.SetContent(formatConnectionList(snapshot()))
			if switchView {
				v.panel.ScrollToBottom()
			}
		}
	})
}

func (v *topologyView) run() {
	defer close(v.done)
	ticker := time.NewTicker(topologyRefreshInterval)
	defer ticker.Stop()
	for v.ctx.Err() == nil {
		select {
		case <-v.ctx.Done():
			return
		case <-v.request:
		case <-ticker.C:
		}
		v.refresh()
	}
}

func (v *topologyView) shutdown() {
	v.stop()
	<-v.done
}

func (v *topologyView) refresh() {
	var active context.Context
	v.gate.do(v.ctx, func() { active = v.active })
	if active == nil {
		return
	}
	ctx, cancel := context.WithTimeout(active, 5*time.Second)
	defer cancel()
	response, err := v.client.GetConnectionMap(ctx, &pb.NullRequest{})
	v.gate.do(active, func() {
		_, height := v.panel.Size()
		firstLine := 0
		if v.snapshot != nil && height > 0 {
			firstLine = max(0, v.panel.ContentLines()-height-v.panel.ScrollOffset())
		}
		problem := ""
		if err != nil {
			problem = "Core unavailable"
			switch status.Code(err) {
			case codes.Unimplemented:
				problem = "Core upgrade required"
			case codes.DeadlineExceeded:
				problem = "Query timed out"
			}
		} else if response.GetLocalPubKey() == "" || response.GetTopology().GetMap()[response.GetLocalPubKey()] == nil {
			problem = "Empty topology response"
		} else {
			v.snapshot, v.updated = response, time.Now()
		}
		title := "Topology"
		if problem != "" && v.snapshot != nil {
			title = "Topology (stale)"
		}
		if v.panel.Title() != title {
			v.panel.SetTitle(title)
		}
		v.panel.SetContent(formatTopology(v.snapshot, v.updated, problem))
		// Raw panels measure offsets from the bottom. Preserve the top visible
		// line and use a finite offset so Page Down works after the first load.
		_, height = v.panel.Size()
		if height > 0 {
			want := max(0, v.panel.ContentLines()-height-firstLine)
			if delta := want - v.panel.ScrollOffset(); delta > 0 {
				v.panel.ScrollUp(delta)
			} else if delta < 0 {
				v.panel.ScrollDown(-delta)
			}
		}
	})
}

func formatTopology(snapshot *pb.CoreConnectionMapResponse, updated time.Time, problem string) string {
	var text strings.Builder
	if snapshot == nil {
		if problem == "" {
			text.WriteString("Loading topology…\n")
		} else {
			fmt.Fprintf(&text, "%s\n", problem)
		}
		text.WriteString("\n/map to refresh\n/connections to return")
		return text.String()
	}
	graph := snapshot.GetTopology()
	rows := graph.GetMap()
	local := snapshot.GetLocalPubKey()
	keys := make([]string, 0, len(rows))
	for key, row := range rows {
		if key != "" && key != local && row != nil {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	if rows[local] != nil && local != "" {
		keys = append([]string{local}, keys...)
	}
	fmt.Fprintf(&text, "Node reports %d\nUpdated %s\n", len(keys), updated.Format("15:04:05"))
	if problem != "" {
		fmt.Fprintf(&text, "%s\n%s\n", tui.Styled(tui.Color(0xF2BD66), "Stale snapshot"), problem)
	}
	if graph.GetPartial() {
		fmt.Fprintf(&text, "%s\n", tui.Styled(tui.Color(0xF2BD66), "Partial topology"))
	}
	text.WriteString("/map to refresh\n/connections to return\n")
	label := func(key string) string {
		if name := topologyLabel(snapshot.GetPeerNames()[key], 16); name != "" {
			return name
		}
		return topologyLabel(key, 12)
	}
	for _, key := range keys {
		marker := "◇"
		if key == local {
			marker = "◆"
		}
		row := rows[key]
		fmt.Fprintf(&text, "\n%s %s\n", marker, label(key))
		if key == local {
			text.WriteString("  Local node\n")
		}
		writeTopologyRow(&text, row, label)
	}
	return strings.TrimRight(text.String(), "\n")
}

func writeTopologyRow(text *strings.Builder, row *jetty_grpc.List, label func(string) string) {
	peers := slices.Clone(row.GetList())
	slices.Sort(peers)
	peers = slices.Compact(peers)
	peers = slices.DeleteFunc(peers, func(key string) bool { return key == "" })
	if len(peers) == 0 {
		text.WriteString("  No online peers\n")
	}
	relayed := make(map[string]bool, len(row.GetRelayedPeers()))
	for _, key := range row.GetRelayedPeers() {
		relayed[key] = true
	}
	for _, peer := range peers {
		fmt.Fprintf(text, "  ├─ %s\n", label(peer))
		switch via := row.GetRelay()[peer]; {
		case via != "":
			fmt.Fprintf(text, "  │  Via %s\n", label(via))
		case relayed[peer]:
			text.WriteString("  │  Via unknown relay\n")
		default:
			fmt.Fprintf(text, "  │  %s\n", tui.Styled(tui.Color(0x7EC87A), "Direct"))
		}
	}
	sessions := slices.Clone(row.GetRelaySessions())
	sessions = slices.DeleteFunc(sessions, func(s *jetty_grpc.RelaySession) bool {
		return s.GetSourcePubKey() == "" || s.GetTargetPubKey() == ""
	})
	if len(sessions) > 0 {
		fmt.Fprintf(text, "  Transit sessions %d\n", len(sessions))
	}
	for _, session := range sessions {
		fmt.Fprintf(text, "  ├─ %s\n  │  → %s\n", label(session.GetSourcePubKey()), label(session.GetTargetPubKey()))
		if id := topologyLabel(session.GetSourceForwardId(), 12); id != "" {
			fmt.Fprintf(text, "  │  In  %s\n", id)
		}
		if id := topologyLabel(session.GetTargetForwardId(), 12); id != "" {
			fmt.Fprintf(text, "  │  Out %s\n", id)
		}
	}
}

// Node names and relay reports are peer-supplied. Strip terminal controls and
// limit labels to fit the sidebar, including when the terminal is narrow.
func topologyLabel(raw string, limit int) string {
	clean := strings.Map(func(r rune) rune {
		if !unicode.IsPrint(r) {
			return -1
		}
		return r
	}, raw)
	runes := []rune(strings.TrimSpace(clean))
	if len(runes) > limit {
		return string(runes[:limit-1]) + "…"
	}
	return string(runes)
}
