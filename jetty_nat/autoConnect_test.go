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
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestLoadAutoConnKeysRecognizesMixedTargets(t *testing.T) {
	key := strings.Repeat("ab", 32)
	path := filepath.Join(t.TempDir(), "autoconn")
	content := "# mixed targets\r\n\n" + key + " = NAS\n" +
		"192.0.2.1:5502 = IPv4\n[2001:db8::1]:5502 IPv6\n" +
		"localhost:5504 = lighthouse\n" + key + " duplicate\n" +
		"192.0.2.1:5502 duplicate\n" +
		" = empty target\ninvalid-key\n" + strings.Repeat("z", 64) + "\n" +
		"192.0.2.1\n192.0.2.1:0\n192.0.2.1:65536\n" +
		"192.0.2.1:abc\n:5502\n2001:db8::1:5502\n" +
		"https://localhost:5502\n"
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	want := []string{key, "192.0.2.1:5502", "[2001:db8::1]:5502", "localhost:5504"}
	if got := LoadAutoConnKeys(path); !reflect.DeepEqual(got, want) {
		t.Fatalf("targets = %q, want %q", got, want)
	}
}

func TestAutoConnectTargetsWaitsForAllAddressesBeforePubKeys(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	key := strings.Repeat("ab", 32)
	started := make(chan string, 2)
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	var completed, pubCalls atomic.Int32
	done := make(chan struct{})
	go func() {
		defer close(done)
		autoConnectTargets(ctx, []string{key, "127.0.0.1:5504", key, "127.0.0.1:5502", "127.0.0.1:5504"},
			func(addr net.Addr) (*Info, error) {
				started <- addr.String()
				select {
				case <-release:
				case <-ctx.Done():
				}
				completed.Add(1)
				return nil, errors.New("unreachable address")
			},
			func(got string) error {
				pubCalls.Add(1)
				if got != key || completed.Load() != 2 {
					t.Errorf("pubkey %q started after only %d addresses completed", got, completed.Load())
				}
				return nil
			})
	}()
	for range 2 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("address phase did not start both targets")
		}
	}
	if pubCalls.Load() != 0 {
		t.Fatal("pubkey phase started while address attempts were still blocked")
	}
	close(release)
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("auto connect did not finish")
	}
	if completed.Load() != 2 || pubCalls.Load() != 1 {
		t.Fatalf("completed addresses = %d, pubkey calls = %d", completed.Load(), pubCalls.Load())
	}
}
