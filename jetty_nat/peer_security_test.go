package JettyNat

import (
	"bytes"
	"context"
	"core/auth"
	"core/jetty_grpc"
	"net/netip"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestControlAdmissionGatesBusinessRPCs(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	info := &Info{ctx: ctx}
	handshake := map[string]bool{"GetPeerInfo": true, "AuthChallenge": true, "AwaitPeerApproval": true}
	for _, method := range jetty_grpc.ControlService_ServiceDesc.Methods {
		t.Run(method.MethodName, func(t *testing.T) {
			called := false
			meta := &grpc.UnaryServerInfo{FullMethod: "/" + jetty_grpc.ControlService_ServiceDesc.ServiceName + "/" + method.MethodName}
			_, err := info.requirePeerApproval(ctx, nil, meta, func(context.Context, any) (any, error) {
				called = true
				return nil, nil
			})
			if handshake[method.MethodName] {
				if !called || err != nil {
					t.Fatalf("handshake RPC blocked: %v", err)
				}
			} else if called || status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("business RPC reached handler before admission: called=%v err=%v", called, err)
			}
		})
	}
	assertStreamingGate := func(want codes.Code) {
		t.Helper()
		called := false
		err := info.requirePeerStreamApproval(nil, nil, nil, func(any, grpc.ServerStream) error {
			called = true
			return nil
		})
		if status.Code(err) != want || called != (want == codes.OK) {
			t.Fatalf("stream gate: called=%v, status=%v, want %v", called, status.Code(err), want)
		}
	}
	assertStreamingGate(codes.FailedPrecondition)
	info.authorized.Store(true)
	assertStreamingGate(codes.OK)
	cancel()
	assertStreamingGate(codes.FailedPrecondition)
}

func TestAuthSignatureBoundToSessionAndBothKeys(t *testing.T) {
	responder, privateKey, err := auth.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	initiator := strings.Repeat("11", authPublicKeySize)
	challenge := bytes.Repeat([]byte{1}, authChallengeSize)
	exporter := bytes.Repeat([]byte{2}, authExporterSize)
	payload, err := authChallengePayload(challenge, exporter, initiator)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := authChallengeDigest(payload, responder)
	if err != nil {
		t.Fatal(err)
	}
	signature, err := auth.SignChallenge(privateKey, digest)
	if err != nil || !auth.VerifySignature(responder, digest, signature) {
		t.Fatalf("valid session proof was rejected: %v", err)
	}
	otherKey := strings.Repeat("33", authPublicKeySize)
	cases := []struct {
		name      string
		exporter  []byte
		initiator string
		responder string
	}{
		{"different session", bytes.Repeat([]byte{3}, authExporterSize), initiator, responder},
		{"different initiator", exporter, otherKey, responder},
		{"different responder", exporter, initiator, otherKey},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			otherPayload, err := authChallengePayload(challenge, test.exporter, test.initiator)
			if err != nil {
				t.Fatal(err)
			}
			otherDigest, err := authChallengeDigest(otherPayload, test.responder)
			if err != nil {
				t.Fatal(err)
			}
			if auth.VerifySignature(responder, otherDigest, signature) {
				t.Fatal("proof was accepted after its binding changed")
			}
		})
	}
}

func TestPeerForwardPermissionsRequireMatchingScope(t *testing.T) {
	key := strings.Repeat("11", authPublicKeySize)
	cfg := &AppConfig{
		Forward:   ForwardConfig{On: true},
		Whitelist: map[string]string{key: "peer"},
		peerPermissions: map[string]peerPermission{
			key: {ForwardDial: []forwardPermissionRule{{Network: "127.0.0.1/32", Protocol: "tcp", PortStart: 7000, PortEnd: 7002}}},
		},
	}
	for _, test := range []struct {
		endpoint string
		protocol string
		listen   bool
		want     bool
	}{
		{"127.0.0.1:7001", "tcp", false, true},
		{"127.0.0.1:7001", "tcp", true, false},
		{"127.0.0.1:7001", "udp", false, false},
		{"127.0.0.1:7003", "tcp", false, false},
		{"127.0.0.2:7001", "tcp", false, false},
		{"localhost:7001", "tcp", false, false},
	} {
		if got := cfg.allowsForward(key, test.endpoint, test.protocol, test.listen); got != test.want {
			t.Errorf("permission for %s/%s (listen=%v) = %v, want %v", test.endpoint, test.protocol, test.listen, got, test.want)
		}
	}
	permission := cfg.peerPermissions[key]
	permission.ForwardDial = append(permission.ForwardDial, forwardPermissionRule{Network: "0.0.0.0/32", Protocol: "tcp", PortStart: 7001, PortEnd: 7001})
	cfg.peerPermissions[key] = permission
	if cfg.allowsForward(key, "0.0.0.0:7001", "tcp", false) {
		t.Fatal("unspecified address received dial permission")
	}
	cfg.Forward.On = false
	if cfg.allowsForward(key, "127.0.0.1:7001", "tcp", false) {
		t.Fatal("forward granted while disabled")
	}
	cfg.Forward.On = true
	delete(cfg.Whitelist, key)
	if cfg.allowsForward(key, "127.0.0.1:7001", "tcp", false) {
		t.Fatal("forward granted to a key outside the whitelist")
	}
}

func TestListenerRecordCannotServeForwardStream(t *testing.T) {
	info := &Info{ctx: t.Context(), Forwards: make(map[string]*Forward)}
	info.authorized.Store(true)
	info.setForward("listener", &Forward{Master: true})
	_, err := (&jettyControlServer{info: info}).ForwardStream(t.Context(), &jetty_grpc.ForwardStreamRequest{ForwardId: "listener"})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("listener record passed the target-side check: %v", err)
	}
}

func TestPendingPeerLimitsReleaseSlots(t *testing.T) {
	pending := pendingPeers{byIP: make(map[netip.Addr]int)}
	ip := netip.AddrFrom4([4]byte{192, 0, 2, 1})
	for range maxPendingPeersPerIP {
		if !pending.acquire(ip) {
			t.Fatal("source limit rejected a connection early")
		}
	}
	if pending.acquire(ip) {
		t.Fatal("source limit was exceeded")
	}
	for i := maxPendingPeersPerIP; i < maxPendingPeers; i++ {
		if !pending.acquire(netip.AddrFrom4([4]byte{198, 51, 100, byte(i)})) {
			t.Fatal("global limit rejected a connection early")
		}
	}
	other := netip.AddrFrom4([4]byte{192, 0, 2, 2})
	if pending.acquire(other) {
		t.Fatal("global limit was exceeded")
	}
	pending.release(ip)
	if !pending.acquire(other) {
		t.Fatal("released registration slot could not be reused")
	}
}

func TestTunNetworkRejectsUnexpectedRoute(t *testing.T) {
	if _, err := validateTunNetwork("10.240.3.0/24", "10.240.3.2", "10.240.3.1"); err != nil {
		t.Fatalf("valid TUN network was rejected: %v", err)
	}
	for _, cidr := range []string{"0.0.0.0/0", "10.0.3.0/24", "10.240.3.1/24", "10.240.4.0/24"} {
		if _, err := validateTunNetwork(cidr, "10.240.3.2", "10.240.3.1"); err == nil {
			t.Errorf("unexpected TUN route %s was allowed", cidr)
		}
	}
}
