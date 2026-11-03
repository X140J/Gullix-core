package tui

import (
	"context"
	"sync"
)

// uiGate serializes application writes that trigger the library's redraw and
// blocks new writes once shutdown starts.
type uiGate struct {
	mu      sync.Mutex
	stopped bool
}

func newUIGate() *uiGate {
	return &uiGate{}
}

func (g *uiGate) do(ctx context.Context, write func()) bool {
	if g == nil || write == nil {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}

	select {
	case <-ctx.Done():
		return false
	default:
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopped {
		return false
	}
	select {
	case <-ctx.Done():
		return false
	default:
	}
	write()
	return true
}

func (g *uiGate) stop() {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.stopped = true
	g.mu.Unlock()
}
