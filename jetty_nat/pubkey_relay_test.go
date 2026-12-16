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
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"net"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"core/jetty_grpc"

	"google.golang.org/grpc"
)

type pubKeyTestClient struct {
	jetty_grpc.ControlServiceClient
	probes   atomic.Int32
	incoming atomic.Int32
}

func (c *pubKeyTestClient) StartForward(_ context.Context, request *jetty_grpc.ForwardRequest, _ ...grpc.CallOption) (*jetty_grpc.ForwardRespown, error) {
	return &jetty_grpc.ForwardRespown{ForwardId: []byte(request.ForwardId), RAddr: "127.0.0.1:9"}, nil
}

func (c *pubKeyTestClient) ToRelayRequest(context.Context, *jetty_grpc.RelayRequest, ...grpc.CallOption) (*jetty_grpc.BaseRespown, error) {
	return &jetty_grpc.BaseRespown{Success: true}, nil
}

func (c *pubKeyTestClient) JettyPubConnect(context.Context, *jetty_grpc.JettyPubConnectRequest, ...grpc.CallOption) (*jetty_grpc.JettyPubConnectRespown, error) {
	c.probes.Add(1)
	return nil, errors.New("not found")
}
func (c *pubKeyTestClient) JettyConnectIncoming(context.Context, *jetty_grpc.JettyConnectIncomingRequest, ...grpc.CallOption) (*jetty_grpc.JettyConnectIncomingRespown, error) {
	c.incoming.Add(1)
	return &jetty_grpc.JettyConnectIncomingRespown{Success: true}, nil
}
func pubKeyTestManager(t *testing.T) *NatInfoManager {
	t.Helper()
	t.Chdir(t.TempDir())
	previous := GetManager()
	m := &NatInfoManager{ctx: context.Background(), Config: &AppConfig{}, jetty: make(map[string]*Info)}
	SetManager(m)
	t.Cleanup(func() { SetManager(previous) })
	return m
}
func pubKeyTestInfo(key string, relay bool, client *pubKeyTestClient) *Info {
	return &Info{PublicKey: key, Name: key, isRelay: relay, Status: Online, Addr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5502}, grpcClient: client}
}
func pubKeyTestRequest(target string) *jetty_grpc.JettyPubConnectRequest {
	return &jetty_grpc.JettyPubConnectRequest{UUID: []byte(uuid.New().String()), FormPubkey: "source", ToPubKey: target, Addr: "192.0.2.1:5502"}
}

func pubKeyTestCall(t *testing.T, caller *Info, ctx context.Context, target string) (*jetty_grpc.JettyPubConnectRespown, error) {
	t.Helper()
	r := pubKeyTestRequest(target)
	response, err := (&jettyControlServer{info: caller}).JettyPubConnect(ctx, r)
	// History is written asynchronously. Await it before t.Chdir restores the
	// process directory, so this test never writes into another test's files.
	if !caller.IsRelay() {
		deadline := time.Now().Add(time.Second)
		for {
			data, readErr := os.ReadFile("tmp/pubkey_connect_history.jsonl")
			if readErr == nil && bytes.Contains(data, []byte(base64.StdEncoding.EncodeToString(r.UUID))) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("history writer did not finish")
			}
			time.Sleep(time.Millisecond)
		}
	}
	return response, err
}
func TestJettyPubConnectExcludesRelayCandidates(t *testing.T) {
	m := pubKeyTestManager(t)
	direct, relay := &pubKeyTestClient{}, &pubKeyTestClient{}
	caller := pubKeyTestInfo("source", false, &pubKeyTestClient{})
	m.jetty["source"] = caller
	directInfo := pubKeyTestInfo("direct", false, direct)
	// 公钥广播搜索会排除私网/回环地址，用公网测试地址表示"可被探测的直连节点"
	directInfo.Addr = &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 5502}
	m.jetty["direct"] = directInfo
	m.jetty["relay"] = pubKeyTestInfo("relay", true, relay)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, _ = pubKeyTestCall(t, caller, ctx, "missing")
	if relay.probes.Load() != 0 {
		t.Fatal("public-key probe was forwarded over a relay connection")
	}
	if direct.probes.Load() != 1 {
		t.Fatal("direct connection was not probed")
	}
}
func TestJettyPubConnectDoesNotAdvertiseRelayTarget(t *testing.T) {
	m := pubKeyTestManager(t)
	client := &pubKeyTestClient{}
	m.jetty["target"] = pubKeyTestInfo("target", true, client)
	caller := pubKeyTestInfo("source", false, &pubKeyTestClient{})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r, err := pubKeyTestCall(t, caller, ctx, "target")
	if err == nil || (r != nil && r.Addr != "") || client.incoming.Load() != 0 {
		t.Fatal("relay target was advertised as directly reachable")
	}
}
func TestJettyPubConnectRejectsRelaySource(t *testing.T) {
	pubKeyTestManager(t)
	caller := pubKeyTestInfo("target", true, &pubKeyTestClient{})
	r, err := pubKeyTestCall(t, caller, context.Background(), "target")
	if err == nil || (r != nil && r.Addr != "") {
		t.Fatal("request over relay source was accepted")
	}
}
func TestToPubKeyConnectExcludesRelayCandidates(t *testing.T) {
	m := pubKeyTestManager(t)
	direct, relay := &pubKeyTestClient{}, &pubKeyTestClient{}
	m.jetty["direct"] = pubKeyTestInfo("direct", false, direct)
	m.jetty["relay"] = pubKeyTestInfo("relay", true, relay)
	if err := m.ToPubKeyConnect(strings.Repeat("11", authPublicKeySize)); err == nil {
		t.Fatal("unexpected discovery success")
	}
	if relay.probes.Load() != 0 {
		t.Fatal("local public-key discovery probed a relay connection")
	}
	if direct.probes.Load() != 1 {
		t.Fatal("local public-key discovery skipped direct connection")
	}
}

func TestJettyPubConnectStillAdvertisesDirectTarget(t *testing.T) {
	m := pubKeyTestManager(t)
	client := &pubKeyTestClient{}
	target := pubKeyTestInfo("target", false, client)
	m.jetty["target"] = target
	caller := pubKeyTestInfo("source", false, &pubKeyTestClient{})
	r, err := pubKeyTestCall(t, caller, context.Background(), "target")
	if err != nil || r == nil || r.Addr != target.Addr.String() || client.incoming.Load() != 1 {
		t.Fatalf("direct target discovery changed: response=%v error=%v", r, err)
	}
}

func TestToPubKeyConnectDoesNotReconnectOfflineRelayTarget(t *testing.T) {
	m := pubKeyTestManager(t)
	client := &pubKeyTestClient{}
	key := strings.Repeat("22", authPublicKeySize)
	target := pubKeyTestInfo(key, true, &pubKeyTestClient{})
	target.Status = Offline
	m.jetty[key] = target
	m.jetty["direct"] = pubKeyTestInfo("direct", false, client)
	if err := m.ToPubKeyConnect(key); err == nil {
		t.Fatal("unexpected discovery success")
	}
	if client.probes.Load() != 1 {
		t.Fatal("offline relay target bypassed direct discovery")
	}
}
