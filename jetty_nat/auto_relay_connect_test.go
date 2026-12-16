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
	"strings"
	"testing"
	"time"

	"core/jetty_grpc"

	"google.golang.org/grpc"
)

func TestAutoRelayRequestRejectsIndirectOrMissingTarget(t *testing.T) {
	m := pubKeyTestManager(t)
	caller := pubKeyTestInfo("source", false, &pubKeyTestClient{})
	m.jetty["source"] = caller
	server := &jettyControlServer{info: caller}
	targetKey := strings.Repeat("ab", 32)
	for _, state := range []string{"missing", "Offline", "relayed"} {
		t.Run(state, func(t *testing.T) {
			target := pubKeyTestInfo(targetKey, state == "relayed", &pubKeyTestClient{})
			if state == "Offline" {
				target.Status = Offline
			}
			if state != "missing" {
				m.jetty[targetKey] = target
			} else {
				delete(m.jetty, targetKey)
			}
			_, err := server.ToRelayRequest(context.Background(), &jetty_grpc.RelayRequest{ToPubKey: targetKey, RequireDirect: true})
			if err == nil || !strings.Contains(err.Error(), "直连") {
				t.Fatalf("expected direct-target guard before discovery/forwarding, got %v", err)
			}
		})
	}
}

type autoRelayTestClient struct {
	jetty_grpc.ControlServiceClient
	targetRTT time.Duration
	request   func(context.Context, *jetty_grpc.RelayRequest) (*jetty_grpc.BaseRespown, error)
	stopped   int
}

func (c *autoRelayTestClient) Test(context.Context, *jetty_grpc.BaseRespown, ...grpc.CallOption) (*jetty_grpc.BaseRespown, error) {
	return &jetty_grpc.BaseRespown{Success: true}, nil
}
func (c *autoRelayTestClient) AutoRelayConnect(_ context.Context, r *jetty_grpc.AutoRelayConnectRequest, _ ...grpc.CallOption) (*jetty_grpc.AutoRelayConnectRespown, error) {
	return &jetty_grpc.AutoRelayConnectRespown{ToPubKey: r.ToPubKey, TargetRttNs: int64(c.targetRTT)}, nil
}
func (c *autoRelayTestClient) StartForward(_ context.Context, request *jetty_grpc.ForwardRequest, _ ...grpc.CallOption) (*jetty_grpc.ForwardRespown, error) {
	return &jetty_grpc.ForwardRespown{ForwardId: []byte(request.ForwardId), RAddr: "127.0.0.1:9"}, nil
}
func (c *autoRelayTestClient) ToRelayRequest(ctx context.Context, r *jetty_grpc.RelayRequest, _ ...grpc.CallOption) (*jetty_grpc.BaseRespown, error) {
	return c.request(ctx, r)
}
func (c *autoRelayTestClient) StopForward(context.Context, *jetty_grpc.ForwardRespown, ...grpc.CallOption) (*jetty_grpc.BaseRespown, error) {
	c.stopped++
	return &jetty_grpc.BaseRespown{Success: true}, nil
}

func TestAutoRelayConnectPublicPath(t *testing.T) {
	m := pubKeyTestManager(t)
	m.Config.Key.PublicKey = strings.Repeat("aa", 32)
	m.Config.Common.ListenPort = "5502"
	target := strings.Repeat("bb", 32)
	var attempts []string
	for i, key := range []string{strings.Repeat("11", 32), strings.Repeat("22", 32)} {
		client := &autoRelayTestClient{targetRTT: time.Duration(i+1) * time.Second}
		client.request = func(ctx context.Context, r *jetty_grpc.RelayRequest) (*jetty_grpc.BaseRespown, error) {
			if !r.RequireDirect {
				t.Error("automatic relay allowed indirect target")
			}
			if _, ok := ctx.Deadline(); !ok {
				t.Error("unbounded connection attempt")
			}
			attempts = append(attempts, key)
			if i == 0 {
				return nil, errors.New("failed relay")
			}
			peer := pubKeyTestInfo(target, true, &pubKeyTestClient{})
			peer.relayPubKey = key
			m.setInfo(target, peer)
			forward, ok := m.jetty[key].GetForwardByID(r.GetForwardId())
			if !ok || forward.relayIngress == nil {
				t.Fatal("relay attempt did not install an ingress record")
			}
			// Simulate registration of the exact QUIC session for this attempt.
			forward.relayIngress.ready <- peer
			return &jetty_grpc.BaseRespown{Success: true}, nil
		}
		peer := &Info{PublicKey: key, Status: Online, grpcClient: client, ctx: m.ctx, Forwards: make(map[string]*Forward)}
		peer.authorized.Store(true)
		m.jetty[key] = peer
	}
	if err := m.AutoRelayConnect(target); err != nil {
		t.Fatal(err)
	}
	if len(attempts) != 2 || !m.jetty[target].IsRelay() || m.jetty[target].relayPubKey != attempts[1] {
		t.Fatalf("attempts = %v, target not relayed", attempts)
	}
	failed := m.jetty[attempts[0]]
	if failed.grpcClient.(*autoRelayTestClient).stopped != 1 || len(failed.Forwards) != 0 {
		t.Fatal("failed attempt was not cleaned up")
	}
}

func TestProbeRelayAddsBothLegs(t *testing.T) {
	remoteRTT := 250 * time.Millisecond
	peer := &Info{grpcClient: &autoRelayTestClient{targetRTT: remoteRTT}}
	rtt, err := probeRelay(context.Background(), peer, "target")
	if err != nil || rtt < remoteRTT || rtt > remoteRTT+time.Second {
		t.Fatalf("two-leg RTT = %s, error = %v", rtt, err)
	}
}
