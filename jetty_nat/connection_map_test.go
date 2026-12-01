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
	"reflect"
	"testing"
	"time"

	"core/jetty_grpc"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestConnectionMapSnapshotKeepsOnlyLivePeers(t *testing.T) {
	m := pubKeyTestManager(t)
	m.Config.Key.PublicKey = "local"
	caller := pubKeyTestInfo("caller", false, nil)
	via := pubKeyTestInfo("target", true, nil)
	via.relayPubKey = "relay"
	offline := pubKeyTestInfo("offline", false, nil)
	offline.SetStatus(Offline)
	m.jetty["caller"], m.jetty["target"], m.jetty["offline"] = caller, via, offline
	noHops := uint32(0)
	resp, err := (&jettyControlServer{info: caller}).GetConnectionMap(context.Background(), &jetty_grpc.GetConnectionMapRequest{RemainingHops: &noHops})
	if err != nil {
		t.Fatal(err)
	}
	row := resp.GetMap()["local"]
	if !reflect.DeepEqual(row.GetList(), []string{"caller", "target"}) || row.GetRelay()["target"] != "relay" {
		t.Fatalf("unexpected local row: %v", row)
	}
}

type connectionMapTestPeer struct {
	jetty_grpc.ControlServiceClient
	query func(context.Context, *jetty_grpc.GetConnectionMapRequest) (*jetty_grpc.GetConnectionMapRespown, error)
}

func (c connectionMapTestPeer) GetConnectionMap(ctx context.Context, r *jetty_grpc.GetConnectionMapRequest, _ ...grpc.CallOption) (*jetty_grpc.GetConnectionMapRespown, error) {
	return c.query(ctx, r)
}

func TestConnectionMapHonorsBudgetAndKeepsPartialResults(t *testing.T) {
	m := pubKeyTestManager(t)
	m.Config.Key.PublicKey = "local"
	caller := pubKeyTestInfo("caller", false, nil)
	m.jetty["caller"] = caller
	for _, key := range []string{"a", "b", "c"} {
		peer := pubKeyTestInfo(key, false, nil)
		peer.grpcClient = connectionMapTestPeer{query: func(ctx context.Context, r *jetty_grpc.GetConnectionMapRequest) (*jetty_grpc.GetConnectionMapRespown, error) {
			if _, ok := ctx.Deadline(); !ok || r.GetRemainingHops() != 1 || r.GetNodeBudget() != 1 || !reflect.DeepEqual(r.GetVisited(), []string{"caller", "local"}) {
				t.Errorf("unbounded branch %q: %v", key, r)
			}
			switch key {
			case "a":
				return &jetty_grpc.GetConnectionMapRespown{Map: map[string]*jetty_grpc.List{"a": {List: []string{"local"}}}}, nil
			case "b":
				return nil, status.Error(codes.Unimplemented, "legacy node")
			default:
				t.Error("queried a branch beyond the budget")
				return nil, nil
			}
		}}
		m.jetty[key] = peer
	}
	budget := uint32(3)
	req := &jetty_grpc.GetConnectionMapRequest{NodeBudget: &budget, Map: map[string]*jetty_grpc.List{"untrusted": {}}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	resp, err := (&jettyControlServer{info: caller}).GetConnectionMap(ctx, req)
	if err != nil || !resp.GetPartial() || len(resp.GetMap()) != 2 || resp.GetMap()["a"] == nil || resp.GetMap()["local"] == nil {
		t.Fatalf("unexpected partial result: %v, %v", resp, err)
	}
	if len(req.GetMap()) != 1 || req.GetMap()["untrusted"] == nil {
		t.Fatalf("request was mutated: %v", req)
	}
}
