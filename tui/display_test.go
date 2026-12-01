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

	pb "core/core_grpc"
)

func TestFormatConnectionListUsesCompactTable(t *testing.T) {
	got := formatConnectionList([]*pb.InfoDTO{
		{Name: "node-a", Addr: "192.168.1.10:9000", Status: "connected", ForwardNum: 2},
		{Name: "node-b", Addr: "10.0.0.2:9000", Status: "offline"},
	})

	for _, want := range []string{"Connections (2)", "Status", "Name", "Address", "Forwards", "Online", "Offline", "node-a", "node-b", "2"} {
		if !strings.Contains(got, want) {
			t.Fatalf("formatted connection list missing %q: %q", want, got)
		}
	}
	if strings.Contains(got, "Name:") || strings.Contains(got, "Addr:") {
		t.Fatalf("formatted connection list still uses verbose fields: %q", got)
	}
}

func TestFormatConnectionListShowsDelay(t *testing.T) {
	for _, tt := range []struct{ name, delay, want string }{
		{"milliseconds", "12.345ms", "12.345ms"},
		{"microseconds", "850µs", "850µs"},
		{"zero", "0s", "0s"},
		{"empty", "", "--"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := formatConnectionList([]*pb.InfoDTO{
				{Name: "node-a", Status: "Online", Delay: tt.delay},
			})
			if !strings.Contains(got, "  Delay  "+tt.want+"\n") {
				t.Fatalf("missing node delay %q in:\n%s", tt.want, got)
			}
		})
	}
}

func TestMashStatusPanelUsesReadableLabels(t *testing.T) {
	got := MashStatusPanel(coreStatus{
		alive:      true,
		connectNum: 3,
		forwardNum: 2,
		speed:      currentSpeed{Up: 1024, Down: 2048},
		network:    "STUN reachable · 203.0.113.4:50000",
	})

	for _, want := range []string{"Core Status", "Online", "Connections", "Port Forwards", "Upload", "Download", "1.00 KB/s", "2.00 KB/s", "Network", "STUN reachable", "203.0.113.4:50000"} {
		if !strings.Contains(got, want) {
			t.Fatalf("status panel missing %q: %q", want, got)
		}
	}
}

func TestFormatForwardEventIsReadable(t *testing.T) {
	got := formatForwardEvent("Started", &pb.ForwardDTO{
		Name:       "web",
		Proto:      "tcp",
		LAddr:      "127.0.0.1:8080",
		RAddr:      "10.0.0.2:8080",
		TargetName: "node-b",
	})
	want := "Forward Started · web · TCP · 127.0.0.1:8080 -> 10.0.0.2:8080 · Target node-b"
	if got != want {
		t.Fatalf("unexpected forward event: got %q want %q", got, want)
	}
}
