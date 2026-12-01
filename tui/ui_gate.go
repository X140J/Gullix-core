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
