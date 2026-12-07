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
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"core/auth"
	"core/jetty_grpc"
)

type relayNodeAddress struct {
	Key   string
	Addr  string
	Error string
}

// Each process owns its production manager: the application uses a global
// manager in its RPC handlers, so separate processes are needed for real peers.
func TestAutoRelayNodeProcess(t *testing.T) {
	if os.Getenv("GULLIX_RELAY_TEST_NODE") != "1" {
		return
	}
	t.Chdir(os.Getenv("GULLIX_RELAY_TEST_DIR"))
	m := relayIntegrationManager(t)
	address := relayNodeAddress{Key: m.Config.Key.PublicKey, Addr: "127.0.0.1:" + m.Config.Common.ListenPort}
	if err := json.NewEncoder(os.Stdout).Encode(address); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		var request relayNodeAddress
		if err := json.Unmarshal(scanner.Bytes(), &request); err != nil {
			t.Fatal(err)
		}
		addr, err := net.ResolveUDPAddr("udp", request.Addr)
		if err == nil {
			_, err = m.DirectConnect(addr)
		}
		result := relayNodeAddress{}
		if err != nil {
			result.Error = err.Error()
		}
		if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
			t.Fatal(err)
		}
	}
}

func relayIntegrationManager(t *testing.T) *NatInfoManager {
	t.Helper()
	pub, priv, err := auth.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	socket, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := socket.LocalAddr().(*net.UDPAddr).Port
	_ = socket.Close()
	m, err := CreatManager(&AppConfig{
		Key:    KeyConfig{PublicKey: pub, PrivateKey: priv, PassKey: "relay-test-only"},
		Common: CommonConfig{Name: fmt.Sprintf("node-%d", port), ListenPort: fmt.Sprint(port), CoreGRPCAddr: "127.0.0.1:9000"},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.cancel(); _ = m.quicTransport.Close() })
	return m
}

func TestAutoRelayConnectThreeNodes(t *testing.T) {
	if testing.Short() {
		t.Skip("three-process QUIC integration")
	}
	// Isolate the source manager too: background registration/history workers
	// must not outlive this fixture and touch the next test's working directory.
	if os.Getenv("GULLIX_RELAY_TEST_SOURCE") != "1" {
		executable, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		for _, mode := range []string{"relay", "manual", "unified"} {
			t.Run(mode, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, executable, "-test.run=^TestAutoRelayConnectThreeNodes$", "-test.v", "-test.timeout=30s")
				cmd.Env = append(os.Environ(), "GULLIX_RELAY_TEST_SOURCE=1", "GULLIX_CONNECT_TEST_MODE="+mode)
				output, err := cmd.CombinedOutput()
				if err != nil {
					t.Fatalf("three-node integration: %v\n%s", err, output)
				}
				t.Logf("%s", output)
			})
		}
		return
	}
	t.Chdir(t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	type child struct {
		address relayNodeAddress
		command func(relayNodeAddress)
	}
	start := func() child {
		executable, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		logFile, err := os.Create(filepath.Join(dir, "stderr.log"))
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, executable, "-test.run=^TestAutoRelayNodeProcess$", "-test.timeout=24s")
		cmd.Env = append(os.Environ(), "GULLIX_RELAY_TEST_NODE=1", "GULLIX_RELAY_TEST_DIR="+dir)
		cmd.Stderr = logFile
		in, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = in.Close(); _ = cmd.Process.Kill(); _ = cmd.Wait(); _ = logFile.Close() })
		// Ignore production console messages and decode only our JSON responses.
		lines := make(chan relayNodeAddress, 2)
		go func() {
			defer close(lines)
			scanner := bufio.NewScanner(out)
			for scanner.Scan() {
				var result relayNodeAddress
				if strings.HasPrefix(scanner.Text(), "{") && json.Unmarshal(scanner.Bytes(), &result) == nil {
					select {
					case lines <- result:
					case <-ctx.Done():
						return
					}
				}
			}
		}()
		read := func() relayNodeAddress {
			select {
			case result, ok := <-lines:
				if !ok {
					t.Fatal("node exited before response; inspect test stderr log")
				}
				if result.Error != "" {
					t.Fatal(result.Error)
				}
				return result
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			return relayNodeAddress{}
		}
		return child{address: read(), command: func(request relayNodeAddress) {
			if err := json.NewEncoder(in).Encode(request); err != nil {
				t.Fatal(err)
			}
			read()
		}}
	}
	target, relay := start(), start()
	relay.command(target.address)
	m := relayIntegrationManager(t)
	if err := m.Connect(ctx, relay.address.Addr); err != nil {
		t.Fatal(err)
	}
	connect := m.AutoRelayConnect
	mode := os.Getenv("GULLIX_CONNECT_TEST_MODE")
	if mode == "manual" {
		connect = func(key string) error { return m.RelayConnect(key, relay.address.Key) }
	} else if mode == "unified" {
		connect = func(key string) error { return m.Connect(ctx, key) }
	}
	if err := connect(target.address.Key); err != nil {
		t.Fatal(err)
	}
	peer, ok := m.GetInfoByPubKey(target.address.Key)
	if !ok || peer.GetStatus() != Online {
		t.Fatal("target is not online")
	}
	if mode != "unified" && !peer.IsRelay() {
		t.Fatal("target did not use a relay")
	}
	if err := m.Connect(ctx, target.address.Key); err != nil {
		t.Fatal(err)
	}
	rtt, err := peer.MeasureLatency(ctx, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("three real nodes: target online, relayed=%v, application RTT %s", peer.IsRelay(), rtt)
	if mode == "unified" {
		return
	}
	carrier, ok := m.GetInfoByPubKey(relay.address.Key)
	if !ok || carrier.IsRelay() {
		t.Fatal("relay carrier is not direct")
	}
	noHops := uint32(0)
	query := func(peer *Info, node string) *jetty_grpc.List {
		t.Helper()
		response, err := peer.grpcClient.GetConnectionMap(ctx, &jetty_grpc.GetConnectionMapRequest{RemainingHops: &noHops})
		if err != nil {
			t.Fatal(err)
		}
		row := response.GetMap()[node]
		if row == nil {
			t.Fatalf("missing topology row: %v", response)
		}
		return row
	}
	sourceKey := m.Config.Key.PublicKey
	local, _ := m.connectionMapSnapshot()
	targetRow := query(peer, target.address.Key)
	if local.GetRelay()[target.address.Key] != relay.address.Key || targetRow.GetRelay()[sourceKey] != relay.address.Key || targetRow.GetRelay()[relay.address.Key] != "" {
		t.Fatalf("unexpected relay path: local=%v target=%v", local, targetRow)
	}
	sessions := query(carrier, relay.address.Key).GetRelaySessions()
	if len(sessions) != 1 || sessions[0].GetSourcePubKey() != sourceKey || sessions[0].GetTargetPubKey() != target.address.Key {
		t.Fatalf("unexpected transit session: %v", sessions)
	}
	oneHop, twoNodes := uint32(1), uint32(2)
	graph, err := carrier.grpcClient.GetConnectionMap(ctx, &jetty_grpc.GetConnectionMapRequest{RemainingHops: &oneHop, NodeBudget: &twoNodes})
	if err != nil {
		t.Fatal(err)
	}
	if rows := graph.GetMap(); graph.GetPartial() || len(rows) != 2 || rows[relay.address.Key] == nil || rows[target.address.Key].GetRelay()[sourceKey] != relay.address.Key {
		t.Fatalf("unexpected multi-node topology: %v", graph)
	}
	if err := carrier.StopForwardByID(sessions[0].GetSourceForwardId()); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(4 * time.Second)
	for {
		local, _ = m.connectionMapSnapshot()
		if peer.quic.Conn.Context().Err() != nil && local.GetRelay()[target.address.Key] == "" && len(query(carrier, relay.address.Key).GetRelaySessions()) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("stopped relay is still in the connection map")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
