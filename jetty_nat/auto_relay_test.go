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
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"core/jetty_grpc"
)

func TestAutoRelayConnectRanksBothLegsAndFallsBack(t *testing.T) {
	m := pubKeyTestManager(t)
	m.Config.Key.PublicKey = strings.Repeat("aa", 32)
	target := strings.Repeat("bb", 32)
	fast, slow := strings.Repeat("11", 32), strings.Repeat("22", 32)
	m.jetty[fast] = pubKeyTestInfo(fast, false, &pubKeyTestClient{})
	m.jetty[slow] = pubKeyTestInfo(slow, false, &pubKeyTestClient{})
	offline := pubKeyTestInfo("offline", false, &pubKeyTestClient{})
	offline.Status = Offline
	m.jetty["offline"] = offline
	m.jetty["relayed"] = pubKeyTestInfo("relayed", true, &pubKeyTestClient{})
	var mu sync.Mutex
	var attempts []string
	err := m.autoRelayConnect(context.Background(), target,
		func(_ context.Context, peer *Info, _ string) (time.Duration, error) {
			switch peer.GetPubKey() {
			case fast:
				return 20 * time.Millisecond, nil
			case slow:
				return 60 * time.Millisecond, nil
			default:
				t.Error("ineligible peer was probed")
				return 0, errors.New("ineligible")
			}
		},
		func(_ context.Context, _ string, peer *Info) error {
			mu.Lock()
			defer mu.Unlock()
			attempts = append(attempts, peer.GetPubKey())
			if len(attempts) == 1 {
				return errors.New("best relay failed")
			}
			return nil
		})
	if err != nil || !reflect.DeepEqual(attempts, []string{fast, slow}) {
		t.Fatalf("attempts = %v, error = %v", attempts, err)
	}
}

func TestAutoRelayConnectAlreadyOnline(t *testing.T) {
	m := pubKeyTestManager(t)
	m.Config.Key.PublicKey = strings.Repeat("aa", 32)
	key := strings.Repeat("bb", 32)
	m.jetty[key] = pubKeyTestInfo(key, true, &pubKeyTestClient{})
	if err := m.AutoRelayConnect(key); err != nil {
		t.Fatal(err)
	}
}

func TestAutoRelayConnectInvalidAndUnavailable(t *testing.T) {
	m := pubKeyTestManager(t)
	m.Config.Key.PublicKey = strings.Repeat("aa", 32)
	for _, key := range []string{"", "not-a-key", m.Config.Key.PublicKey, strings.Repeat("bb", 32)} {
		if err := m.AutoRelayConnect(key); err == nil {
			t.Fatalf("unexpected success for invalid or unreachable target %q", key)
		}
	}
}

func TestAutoRelayConnectCancelsProbes(t *testing.T) {
	m := pubKeyTestManager(t)
	key := strings.Repeat("bb", 32)
	m.jetty["relay"] = pubKeyTestInfo("relay", false, &pubKeyTestClient{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- m.autoRelayConnect(ctx, key,
			func(ctx context.Context, _ *Info, _ string) (time.Duration, error) {
				close(entered)
				<-ctx.Done()
				return 0, ctx.Err()
			},
			func(context.Context, string, *Info) error {
				t.Error("connected after cancellation")
				return nil
			})
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("probe never started")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected cancellation, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("auto relay did not stop")
	}
}

func TestAutoRelayProbeRequiresDirectOnlineTarget(t *testing.T) {
	m := pubKeyTestManager(t)
	key := strings.Repeat("bb", 32)
	target := latencyTestInfo(t, nil)
	target.PublicKey, target.Status = key, Online
	m.jetty[key] = target
	server := &jettyControlServer{info: &Info{Status: Online, grpcClient: &pubKeyTestClient{}}}
	request := &jetty_grpc.AutoRelayConnectRequest{ToPubKey: key}
	response, err := server.AutoRelayConnect(context.Background(), request)
	if err != nil || response == nil || response.ToPubKey != key || response.TargetRttNs < 0 {
		t.Fatalf("probe = %v, error = %v", response, err)
	}
	for _, state := range []string{"Offline", "relayed", "missing"} {
		t.Run(state, func(t *testing.T) {
			target.Status = Online
			target.SetRelay(false)
			switch state {
			case "Offline":
				target.Status = Offline
			case "relayed":
				target.SetRelay(true)
			case "missing":
				delete(m.jetty, key)
			}
			if _, err := server.AutoRelayConnect(context.Background(), request); err == nil {
				t.Fatal("ineligible target accepted")
			}
		})
	}
}
