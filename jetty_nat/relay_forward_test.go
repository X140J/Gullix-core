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
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"core/jetty_grpc"

	"github.com/quic-go/quic-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// Each link uses real QUIC data streams and the production control handlers.
// Control RPCs use an isolated in-memory gRPC connection instead of node globals.
func forwardTestLink(t *testing.T) (*Info, *Info) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	tlsConfig, err := GenTLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	listener, err := quic.ListenAddr("127.0.0.1:0", tlsConfig, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	dialCtx, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	client, err := quic.DialAddr(dialCtx, listener.Addr().String(), tlsConfig, nil)
	if err != nil {
		t.Fatal(err)
	}
	server, err := listener.Accept(dialCtx)
	if err != nil {
		t.Fatal(err)
	}
	makeInfo := func(conn *quic.Conn, key string) *Info {
		i := &Info{ctx: ctx, PublicKey: key, Status: Online, Forwards: make(map[string]*Forward), quic: QuicConnection{
			Conn: conn, DataStream: make(map[uint64]*quic.Stream), WaitStream: make(map[uint64]chan *quic.Stream),
		}}
		i.authorized.Store(true)
		t.Cleanup(func() { _ = conn.CloseWithError(0, "test complete") })
		accepted := make(chan struct{})
		go func() { defer close(accepted); i.AcceptDataStream(make(chan error, 1)) }()
		t.Cleanup(func() { _ = conn.CloseWithError(0, "test complete"); <-accepted })
		return i
	}
	a, b := makeInfo(client, "client"), makeInfo(server, "server")
	connect := func(local, remote *Info) {
		lis := bufconn.Listen(1024 * 1024)
		s := grpc.NewServer(grpc.UnaryInterceptor(remote.requirePeerApproval), grpc.StreamInterceptor(remote.requirePeerStreamApproval))
		jetty_grpc.RegisterControlServiceServer(s, &jettyControlServer{info: remote})
		go func() { _ = s.Serve(lis) }()
		t.Cleanup(func() { s.Stop(); _ = lis.Close() })
		cc, err := grpc.NewClient("passthrough:///forward-test", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cc.Close() })
		local.grpcClient = jetty_grpc.NewControlServiceClient(cc)
	}
	connect(a, b)
	connect(b, a)
	t.Cleanup(func() {
		cancel()
		for _, info := range []*Info{a, b} {
			for _, f := range info.snapshotForwards() {
				f.Stop()
			}
			info.forwardWorkers.Wait()
		}
	})
	return a, b
}

func permitTestForward(t *testing.T, customer, master *Info) {
	t.Helper()
	previous := GetManager()
	rule := []forwardPermissionRule{{Network: "127.0.0.1/32", Protocol: "any", PortStart: 1, PortEnd: 65535}}
	cfg := &AppConfig{
		Forward:   ForwardConfig{On: true},
		Whitelist: map[string]string{customer.GetPubKey(): "customer", master.GetPubKey(): "master"},
		peerPermissions: map[string]peerPermission{
			customer.GetPubKey(): {ForwardDial: rule},
			master.GetPubKey():   {ForwardListen: rule},
		},
	}
	SetManager(&NatInfoManager{Config: cfg})
	t.Cleanup(func() { SetManager(previous) })
}

func forwardTestListenAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func forwardTestUDP(t *testing.T) *net.UDPConn {
	t.Helper()
	c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func forwardTestUDPListenAddr(t *testing.T) string {
	t.Helper()
	ln := forwardTestUDP(t)
	addr := ln.LocalAddr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

func forwardTestHop(t *testing.T, customer, master *Info, destination string) string {
	t.Helper()
	id, err := customer.StartForward(&Forward{Name: "relay-test", relay: true, Info: ForwardInfo{LAddr: destination, RAddr: "127.0.0.1:0", Proto: "udp"}})
	if err != nil {
		t.Fatal(err)
	}
	f, ok := master.GetForwardByID(id)
	if !ok {
		t.Fatal("forward was not registered")
	}
	t.Cleanup(f.Stop)
	return f.Info.RAddr
}

func TestRelayUDPFirstPacketAndSessionReuse(t *testing.T) {
	echo := forwardTestUDP(t)
	sources := make(chan string, 8)
	go func() {
		buf := make([]byte, 65535)
		for {
			n, addr, err := echo.ReadFromUDP(buf)
			if err != nil {
				return
			}
			sources <- addr.String()
			_, _ = echo.WriteToUDP(buf[:n], addr)
		}
	}()
	a, relayA := forwardTestLink(t)
	relayB, b := forwardTestLink(t)
	hop1 := forwardTestHop(t, a, relayA, echo.LocalAddr().String())
	hop2 := forwardTestHop(t, relayB, b, hop1)
	addr, err := net.ResolveUDPAddr("udp", hop2)
	if err != nil {
		t.Fatal(err)
	}
	clients := []*net.UDPConn{forwardTestUDP(t), forwardTestUDP(t)}
	firstSources := make(map[int]string)
	for n := range 6 {
		clientID := n % len(clients)
		client := clients[clientID]
		payload := fmt.Appendf(nil, "relay-client-%d-packet-%d", clientID, n)
		if _, err := client.WriteToUDP(payload, addr); err != nil {
			t.Fatal(err)
		}
		_ = client.SetReadDeadline(time.Now().Add(2 * time.Second))
		buf := make([]byte, 128)
		count, _, err := client.ReadFromUDP(buf)
		if err != nil {
			t.Fatalf("packet %d failed across two relay hops: %v", n, err)
		}
		if string(buf[:count]) != string(payload) {
			t.Fatalf("unexpected response: %q", buf[:count])
		}
		source := <-sources
		if firstSource, ok := firstSources[clientID]; !ok {
			firstSources[clientID] = source
		} else if source != firstSource {
			t.Fatalf("UDP session changed source: %s -> %s", firstSource, source)
		}
	}
	if firstSources[0] == firstSources[1] {
		t.Fatal("different UDP clients shared a session")
	}
}

func TestForwardStreamAcknowledgesBeforeFirstUDPFrame(t *testing.T) {
	customer, master := forwardTestLink(t)
	echo := forwardTestUDP(t)
	id := "rpc-ordering"
	customer.setForward(id, &Forward{relay: true, Info: ForwardInfo{Proto: "udp", LAddr: echo.LocalAddr().String(), RAddr: "127.0.0.1:0"}})
	stream, streamID, err := master.OpenDataStream()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stream.CancelRead(0); stream.CancelWrite(0) })
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r, err := master.grpcClient.ForwardStream(ctx, &jetty_grpc.ForwardStreamRequest{ForwardId: id, StreamID: streamID})
	if err != nil {
		t.Fatalf("control RPC must acknowledge before first UDP frame: %v", err)
	}
	if !r.Success {
		t.Fatal("control RPC rejected stream")
	}
}

// Keep the framing helpers exercised independently of network timing.
func TestUDPFrameRoundTrip(t *testing.T) {
	r, w := io.Pipe()
	go func() { defer w.Close(); _ = writeUdpFrame(w, []byte("hello")) }()
	data, err := readUdpFrame(r)
	_ = r.Close()
	if err != nil || string(data) != "hello" {
		t.Fatalf("frame = %q, error = %v", data, err)
	}
}

func TestRelayQUICHandshakeAcrossTwoUDPHops(t *testing.T) {
	tlsConfig, err := GenTLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	listener, err := quic.ListenAddr("127.0.0.1:0", tlsConfig, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	a, relayA := forwardTestLink(t)
	relayB, b := forwardTestLink(t)
	hop1 := forwardTestHop(t, a, relayA, listener.Addr().String())
	hop2 := forwardTestHop(t, relayB, b, hop1)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	client, err := quic.DialAddr(ctx, hop2, tlsConfig, nil)
	if err != nil {
		t.Fatalf("relayed QUIC handshake failed: %v", err)
	}
	defer client.CloseWithError(0, "test complete")
	server, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer server.CloseWithError(0, "test complete")
	s, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	_ = s.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := s.Write([]byte("relayed-quic")); err != nil {
		t.Fatal(err)
	}
	r, err := server.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = r.SetDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, len("relayed-quic"))
	if _, err := io.ReadFull(r, buf); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Write(buf); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(s, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "relayed-quic" {
		t.Fatalf("unexpected QUIC payload %q", buf)
	}
}

func TestForwardStreamRejectsInvalidDestination(t *testing.T) {
	customer, master := forwardTestLink(t)
	id := "invalid-destination"
	customer.setForward(id, &Forward{Info: ForwardInfo{Proto: "udp", LAddr: "invalid-address"}})
	s, sid, err := master.OpenDataStream()
	if err != nil {
		t.Fatal(err)
	}
	defer s.CancelRead(0)
	defer s.CancelWrite(0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := master.grpcClient.ForwardStream(ctx, &jetty_grpc.ForwardStreamRequest{ForwardId: id, StreamID: sid}); err == nil {
		t.Fatal("invalid destination was acknowledged as successful")
	}
}

func TestUDPForwardCancellationReleasesListener(t *testing.T) {
	customer, master := forwardTestLink(t)
	addr := forwardTestHop(t, customer, master, "127.0.0.1:9")
	f := master.snapshotForwards()[0]
	f.Stop()
	deadline := time.Now().Add(time.Second)
	for {
		c, err := net.ListenPacket("udp4", addr)
		if err == nil {
			_ = c.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("canceled forward still owns listener %s: %v", addr, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
