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
	"core/core_grpc"
	JettyNat "core/jetty_nat"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/pion/stun/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func TestGetViewInfoTransportsNetworkObservation(t *testing.T) {
	socket, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		b := make([]byte, 2048)
		n, peer, e := socket.ReadFromUDP(b)
		if e != nil {
			return
		}
		request := &stun.Message{Raw: b[:n]}
		if request.Decode() != nil {
			return
		}
		reply := stun.MustBuild(stun.NewTransactionIDSetter(request.TransactionID), stun.BindingSuccess,
			&stun.XORMappedAddress{IP: net.ParseIP("198.51.100.8"), Port: 45679})
		_, _ = socket.WriteToUDP(reply.Raw, peer)
	}()
	t.Cleanup(func() { socket.Close(); <-done })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	manager := &JettyNat.NatInfoManager{}
	_, err = manager.RefreshNetworkDiagnostic(ctx, socket.LocalAddr().String())
	if !errors.Is(err, JettyNat.ErrBehaviorDiscoveryUnsupported) {
		t.Fatal(err)
	}
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	core_grpc.RegisterCoreEngineServer(server, &CoreGrpcServer{coreMgr: manager})
	served := make(chan struct{})
	go func() { defer close(served); _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); listener.Close(); <-served })
	conn, err := grpc.NewClient("passthrough:///network-test", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	response, err := core_grpc.NewCoreEngineClient(conn).GetViewInfo(ctx, &core_grpc.NullRequest{})
	if err != nil {
		t.Fatal(err)
	}
	diagnostic := response.GetNetworkDiagnostic()
	if diagnostic == nil || !diagnostic.Reachable || diagnostic.MappedAddr != "198.51.100.8:45679" || diagnostic.State != "unsupported" || diagnostic.Mapping != "unknown" {
		t.Fatalf("unexpected network RPC: %v", response)
	}
	if diagnostic.CheckedAt == "" || diagnostic.Scope != "ipv4_diagnostic_socket" {
		t.Fatalf("missing provenance: %v", diagnostic)
	}
}
