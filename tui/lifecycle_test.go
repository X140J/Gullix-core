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
	"strings"
	"sync"
	"testing"
	"time"

	pb "core/core_grpc"
)

func TestConnectionsSnapshotIsSafeAndIndependent(t *testing.T) {
	var c connections
	initial := []*pb.InfoDTO{{Name: "node-a"}}
	c.refreshConnection(initial)

	initial[0] = &pb.InfoDTO{Name: "mutated"}
	names := c.infosNameToStrings()
	if len(names) != 1 || names[0] != "node-a" {
		t.Fatalf("snapshot changed through caller-owned slice: %v", names)
	}

	const workers = 8
	const iterations = 1000
	var wg sync.WaitGroup
	wg.Add(workers * 2)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				c.refreshConnection([]*pb.InfoDTO{{Name: "node-a"}})
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				_ = c.infosNameToStrings()
			}
		}()
	}
	wg.Wait()
}

func TestSendWithContextStopsWhenCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := make(chan int, 1)
	ch <- 1
	cancel()

	if sendWithContext(ctx, ch, 2) {
		t.Fatal("sendWithContext reported success on a canceled, full channel")
	}
}

func TestNewRefreshUpdaterCoalescesRequestsAndStops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	refreshes := make(chan struct{}, 2)
	request, stop := newRefreshUpdater(ctx, func() {
		refreshes <- struct{}{}
	})

	for i := 0; i < 20; i++ {
		request()
	}

	select {
	case <-refreshes:
	case <-time.After(time.Second):
		t.Fatal("coalesced refresh was not delivered")
	}

	select {
	case <-refreshes:
		t.Fatal("burst generated more than one refresh")
	case <-time.After(250 * time.Millisecond):
	}

	stop()
	request()
	select {
	case <-refreshes:
		t.Fatal("refresh ran after updater stopped")
	case <-time.After(250 * time.Millisecond):
	}
}

func TestUIGateStopsPanelWrites(t *testing.T) {
	gate := newUIGate()
	called := false

	if !gate.do(context.Background(), func() { called = true }) {
		t.Fatal("active UI gate rejected a write")
	}
	gate.stop()
	if gate.do(context.Background(), func() { called = true }) {
		t.Fatal("stopped UI gate accepted a write")
	}
	if !called {
		t.Fatal("active UI gate did not execute the write")
	}
}

func TestStatusUpdatesRefreshConnectionDelay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	sub := &subscriber{coreStatusCh: make(chan coreStatus, 1)}
	refreshed := make(chan struct{}, 2)
	statuses := make(chan string, 2)
	done := StartEventForwarder(ctx, nil, nil, sub,
		func() { refreshed <- struct{}{} },
		func(s string) { statuses <- s }, newUIGate())
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("event forwarder did not stop")
		}
	})
	for _, network := range []string{"Checking...", "Mapping: endpoint_independent"} {
		sub.coreStatusCh <- coreStatus{alive: true, network: network}
		select {
		case rendered := <-statuses:
			if !strings.Contains(rendered, network) {
				t.Fatalf("network observation was not refreshed: %q", rendered)
			}
		case <-time.After(time.Second):
			t.Fatal("status update was not forwarded")
		}
		select {
		case <-refreshed:
		case <-time.After(time.Second):
			t.Fatal("periodic status update did not request fresh connection delays")
		}
	}
}
