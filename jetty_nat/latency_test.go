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
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestMeasureTCPLatency(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	peerClosed := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			peerClosed <- err
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		var buf [1]byte
		_, err = conn.Read(buf[:])
		peerClosed <- err
	}()

	latency, err := MeasureTCPLatency(context.Background(), listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if latency < 0 {
		t.Fatalf("expected non-negative latency, got %s", latency)
	}
	t.Logf("TCP %s: %s", listener.Addr(), latency)
	select {
	case err := <-peerClosed:
		if err != io.EOF {
			t.Fatalf("expected probe to close without sending application data, got %v", err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("probe did not close its connection")
	}
}

func TestMeasureTCPLatencyRejectsInvalidInput(t *testing.T) {
	for _, tt := range []struct {
		name    string
		ctx     context.Context
		address string
		timeout time.Duration
	}{
		{"zero timeout", context.Background(), "127.0.0.1:1", 0},
		{"negative timeout", context.Background(), "127.0.0.1:1", -time.Second},
		{"nil context", nil, "127.0.0.1:1", time.Second},
		{"empty address", context.Background(), "", time.Second},
		{"missing port", context.Background(), "127.0.0.1", time.Second},
		{"invalid IP", context.Background(), "999.0.0.1:80", time.Second},
		{"hostname", context.Background(), "localhost:80", time.Second},
		{"zero port", context.Background(), "127.0.0.1:0", time.Second},
		{"invalid port", context.Background(), "127.0.0.1:65536", time.Second},
		{"IPv6 without brackets", context.Background(), "::1:80", time.Second},
	} {
		t.Run(tt.name, func(t *testing.T) {
			latency, err := MeasureTCPLatency(tt.ctx, tt.address, tt.timeout)
			if err == nil || latency != 0 {
				t.Fatalf("expected zero latency and validation error, got %s, %v", latency, err)
			}
			var opErr *net.OpError
			if errors.As(err, &opErr) {
				t.Fatalf("invalid input reached network dial: %v", err)
			}
		})
	}
}

func TestMeasureTCPLatencyContext(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	for _, tt := range []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
		want error
	}{
		{"canceled", func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx, cancel
		}, context.Canceled},
		{"expired deadline", func() (context.Context, context.CancelFunc) {
			return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		}, context.DeadlineExceeded},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := tt.ctx()
			defer cancel()
			latency, err := MeasureTCPLatency(ctx, listener.Addr().String(), time.Second)
			if latency != 0 || !errors.Is(err, tt.want) {
				t.Fatalf("expected zero latency and %v, got %s, %v", tt.want, latency, err)
			}
		})
	}
}

func TestMeasureTCPLatencyConnectionRefused(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	latency, err := MeasureTCPLatency(context.Background(), address, time.Second)
	var opErr *net.OpError
	if latency != 0 || !errors.As(err, &opErr) {
		t.Fatalf("expected zero latency and network error, got %s, %v", latency, err)
	}
}

func TestMeasureTCPLatencyIPv6(t *testing.T) {
	listener, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skipf("IPv6 loopback unavailable: %v", err)
	}
	defer listener.Close()
	latency, err := MeasureTCPLatency(context.Background(), listener.Addr().String(), time.Second)
	if err != nil || latency < 0 {
		t.Fatalf("expected non-negative IPv6 latency, got %s, %v", latency, err)
	}
	t.Logf("TCP %s: %s", listener.Addr(), latency)
}
