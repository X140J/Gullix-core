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
	"net"
	"reflect"
	"strings"
	"testing"
)

func TestConnectTargetRoutesAndFallsBack(t *testing.T) {
	key := strings.Repeat("ab", 32)
	failure := errors.New("discovery failed")
	for _, tt := range []struct {
		name, target string
		discoveryErr error
		want         []string
	}{
		{"IPv4", "127.0.0.1:5502", nil, []string{"address"}},
		{"IPv6", "[::1]:5502", nil, []string{"address"}},
		{"hostname", "localhost:5502", nil, []string{"address"}},
		{"key", key, nil, []string{"key"}},
		{"fallback", key, failure, []string{"key", "relay"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var calls []string
			err := connectTarget(context.Background(), tt.target,
				func(ctx context.Context, addr net.Addr) error {
					calls = append(calls, "address")
					if addr.String() == "" {
						t.Error("empty address")
					}
					return nil
				},
				func(ctx context.Context, target string) error {
					calls = append(calls, "key")
					if target != key {
						t.Error("key changed")
					}
					return tt.discoveryErr
				},
				func(ctx context.Context, target string) error { calls = append(calls, "relay"); return nil })
			if err != nil || !reflect.DeepEqual(calls, tt.want) {
				t.Fatalf("calls=%v err=%v want=%v", calls, err, tt.want)
			}
		})
	}
}

func TestConnectTargetRejectsInvalidInputBeforeNetwork(t *testing.T) {
	for _, target := range []string{"", "invalid-key", strings.Repeat("zz", 32), strings.Repeat("a", 63), "127.0.0.1", "127.0.0.1:0", "127.0.0.1:65536", "::1:5502", ":5502", "https://localhost:5502", "127.0.0.1:5502 extra"} {
		t.Run(target, func(t *testing.T) {
			called := false
			err := connectTarget(context.Background(), target, func(context.Context, net.Addr) error { called = true; return nil }, func(context.Context, string) error { called = true; return nil }, func(context.Context, string) error { called = true; return nil })
			if err == nil || called {
				t.Fatalf("invalid target dispatched: called=%v err=%v", called, err)
			}
		})
	}
}

func TestConnectTargetCancellationPreventsRelay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := connectTarget(ctx, strings.Repeat("ab", 32), nil, func(context.Context, string) error { cancel(); return context.Canceled }, func(context.Context, string) error { t.Error("relay after cancellation"); return nil })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error=%v", err)
	}
}

func TestConnectTargetPreservesBothFailures(t *testing.T) {
	discovery, relay := errors.New("discovery"), errors.New("relay")
	err := connectTarget(context.Background(), strings.Repeat("ab", 32), nil, func(context.Context, string) error { return discovery }, func(context.Context, string) error { return relay })
	if !errors.Is(err, discovery) || !errors.Is(err, relay) {
		t.Fatalf("lost cause: %v", err)
	}
}
