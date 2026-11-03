package JettyNat

import (
	"net"
	"testing"
	"time"
)

func TestTrafficMonitorConnCountsUDPBytes(t *testing.T) {
	local, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	remote, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	deadline := time.Now().Add(3 * time.Second)
	_ = local.SetDeadline(deadline)
	_ = remote.SetDeadline(deadline)
	monitored := &TrafficMonitorConn{PacketConn: local}
	payload := make([]byte, 1024)
	if n, err := monitored.WriteTo(payload, remote.LocalAddr()); err != nil || n != len(payload) {
		t.Fatalf("send: n=%d err=%v", n, err)
	}
	buf := make([]byte, 2048)
	if n, _, err := remote.ReadFrom(buf); err != nil || n != len(payload) {
		t.Fatalf("remote receive: n=%d err=%v", n, err)
	}
	if _, err := remote.WriteTo(payload, local.LocalAddr()); err != nil {
		t.Fatal(err)
	}
	if n, _, err := monitored.ReadFrom(buf); err != nil || n != len(payload) {
		t.Fatalf("local receive: n=%d err=%v", n, err)
	}
	rx, tx := monitored.GetAndReset()
	if rx != 1024 || tx != 1024 {
		t.Fatalf("expected raw byte counts 1024/1024, got rx=%d tx=%d", rx, tx)
	}
	t.Logf("1024-byte UDP payload: rx=%d bytes, tx=%d bytes", rx, tx)
	if rx, tx := monitored.GetAndReset(); rx != 0 || tx != 0 {
		t.Fatalf("reset did not clear counters: rx=%d tx=%d", rx, tx)
	}
}
