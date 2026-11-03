package tui

import (
	"context"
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
