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

package load

import (
	"context"
	"core/auth"
	JettyNat "core/jetty_nat"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func loadFixture(t *testing.T, grpcAddr string) (string, string) {
	t.Helper()
	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.Mkdir("config", 0700); err != nil {
		t.Fatal(err)
	}
	pub, priv, err := auth.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	udp, err := net.ListenPacket("udp4", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	port := udp.LocalAddr().(*net.UDPAddr).Port
	udp.Close()
	text := fmt.Sprintf("[KeyConfig]\nPublicKey = %s\nPrivateKey = %s\nPassKey = test-local-key\n[CommonConfig]\nname = test-node\nlistenPort = %d\nCoreGRPCAddr = %s\nWhiteListMode = false\n[LighthouseConfig]\nAutoConnect = false\n[ForwardConfig]\nOn = false\n[TunConfig]\nOn = false\n", pub, priv, port, grpcAddr)
	path := filepath.Join(dir, "config", "core.ini")
	if err := os.WriteFile(path, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	return path, text
}

func TestLoadMissingConfigDoesNotCreate(t *testing.T) {
	t.Chdir(t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err := Load(ctx, cancel)
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected missing config, got %v", err)
	}
	if _, err := os.Stat("config"); !os.IsNotExist(err) {
		t.Fatal("startup created configuration")
	}
}

func TestLoadGeneratesMissingKeyAndStarts(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	path, text := loadFixture(t, addr)
	text = strings.Replace(text, "PublicKey = ", "IgnoredPublicKey = ", 1)
	if err := os.WriteFile(path, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	previous := JettyNat.GetManager()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wg, err := Load(ctx, cancel)
	if err != nil {
		t.Fatal(err)
	}
	manager := JettyNat.GetManager()
	t.Cleanup(func() {
		cancel()
		if manager != nil {
			manager.Cancel()
			if manager.QUICTransport != nil {
				_ = manager.QUICTransport.Close()
			}
		}
		if wg != nil {
			done := make(chan struct{})
			go func() { wg.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("shutdown stuck after credential generation")
			}
		}
		JettyNat.SetManager(previous)
	})
	if manager == nil {
		t.Fatal("startup did not initialize a manager")
	}
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("control listener unavailable after credential generation: %v", err)
	}
	_ = conn.Close()
	persisted, err := os.ReadFile(path)
	if err != nil || string(persisted) == text {
		t.Fatal("startup did not persist generated credentials")
	}
	cfg, err := JettyNat.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("generated identity is invalid: %v", err)
	}
	if cfg.Key != manager.Config.Key || cfg.Key.PassKey != "test-local-key" {
		t.Fatal("persisted credentials differ from the running manager or replaced the passkey")
	}
	after, err := os.ReadFile(path)
	if err != nil || string(after) != string(persisted) {
		t.Fatal("reloading generated credentials rewrote the configuration")
	}
}

func TestLoadReturnsGRPCBindFailureAndClosesUDP(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	loadFixture(t, listener.Addr().String())
	cfg, err := JettyNat.LoadConfig(JettyNat.ConfigPath)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wg, err := Load(ctx, cancel)
	if err == nil {
		cancel()
		if m := JettyNat.GetManager(); m != nil {
			m.Cancel()
			if m.QUICTransport != nil {
				m.QUICTransport.Close()
			}
		}
		if wg != nil {
			wg.Wait()
		}
		t.Fatal("Load reported success with occupied gRPC address")
	}
	if !strings.Contains(err.Error(), listener.Addr().String()) {
		t.Fatalf("missing endpoint in error: %v", err)
	}
	conn, bindErr := net.ListenPacket("udp4", "0.0.0.0:"+cfg.Common.ListenPort)
	if bindErr != nil {
		t.Fatalf("UDP socket leaked after failure: %v", bindErr)
	}
	conn.Close()
}

func TestLoadStartsAndStops(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	path, text := loadFixture(t, addr)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wg, err := Load(ctx, cancel)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("returned before gRPC was listening: %v", err)
	}
	conn.Close()
	cancel()
	if m := JettyNat.GetManager(); m != nil {
		m.Cancel()
		if m.QUICTransport != nil {
			m.QUICTransport.Close()
		}
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown stuck")
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != text {
		t.Fatal("startup changed configuration")
	}
}
