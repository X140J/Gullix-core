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
	"testing"
	"time"

	"core/core_grpc"
	JettyNat "core/jetty_nat"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func TestCoreConnectionMapReturnsLocalSnapshotOverGRPC(t *testing.T) {
	manager := &JettyNat.NatInfoManager{Config: &JettyNat.AppConfig{
		Key: JettyNat.KeyConfig{PublicKey: "local-key"}, Common: JettyNat.CommonConfig{Name: "local-node"},
	}}
	listener := bufconn.Listen(64 * 1024)
	server := grpc.NewServer()
	core_grpc.RegisterCoreEngineServer(server, &CoreGrpcServer{coreMgr: manager})
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close(); <-done })
	conn, err := grpc.NewClient("passthrough:///connection-map-test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	response, err := core_grpc.NewCoreEngineClient(conn).GetConnectionMap(ctx, &core_grpc.NullRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if response.GetLocalPubKey() != "local-key" || response.GetPeerNames()["local-key"] != "local-node" {
		t.Fatalf("local identity missing: %v", response)
	}
	graph := response.GetTopology()
	if graph.GetPartial() || len(graph.GetMap()) != 1 || graph.GetMap()["local-key"] == nil {
		t.Fatalf("unexpected topology: %v", graph)
	}
}
