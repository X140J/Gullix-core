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

package engine

import (
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestGRPCStartupReturnsAfterBinding(t *testing.T) {
	previous := CorePassKey
	CorePassKey = "startup-test"
	defer func() { CorePassKey = previous }()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	done := make(chan error, 1)
	go func() { done <- StartGRPCServer(ctx, &wg, nil, "127.0.0.1:0") }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		cancel()
		<-done
		wg.Wait()
		t.Fatal("startup did not report readiness after binding")
	}
	cancel()
	stopped := make(chan struct{})
	go func() { wg.Wait(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("gRPC did not stop")
	}
}

func TestGRPCStartupReturnsOccupiedPort(t *testing.T) {
	previous := CorePassKey
	CorePassKey = "startup-test"
	defer func() { CorePassKey = previous }()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	err = StartGRPCServer(ctx, &wg, nil, listener.Addr().String())
	if err == nil || !strings.Contains(err.Error(), listener.Addr().String()) {
		t.Fatalf("expected endpoint error, got %v", err)
	}
	wg.Wait()
}
