package JettyNat

import (
	"context"
	"core/jetty_grpc"
	"io"
	"net"
	"testing"
	"time"
)

func TestForwardStoppedIDCannotBeCreatedLate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	info := &Info{ctx: ctx, Forwards: make(map[string]*Forward)}
	handler := &jettyControlServer{info: info}
	if _, err := handler.StopForward(ctx, &jetty_grpc.ForwardRespown{ForwardId: []byte("late-request")}); err != nil {
		t.Fatal(err)
	}
	_, err := handler.StartForward(ctx, &jetty_grpc.ForwardRequest{ForwardId: "late-request", Forward: &jetty_grpc.ForwardServer{Proto: "udp", RAddr: "127.0.0.1:0", LAddr: "127.0.0.1:9"}})
	for _, f := range info.snapshotForwards() {
		defer f.Stop()
	}
	if err == nil {
		t.Fatal("delayed create resurrected a stopped forward")
	}
}

func TestForwardTCPContinuesAfterSetupAndStopsBothWays(t *testing.T) {
	customer, master := forwardTestLink(t)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	destination := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err == nil {
			destination <- c
		}
	}()
	f := &Forward{Info: ForwardInfo{Proto: "tcp", LAddr: ln.Addr().String(), RAddr: "127.0.0.1:0"}}
	setupCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	id, err := customer.startForward(setupCtx, f)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	remote, _ := master.GetForwardByID(id)
	defer remote.Stop()
	c, err := net.DialTimeout("tcp", f.Info.RAddr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var d net.Conn
	select {
	case d = <-destination:
	case <-time.After(time.Second):
		t.Fatal("destination not connected")
	}
	defer d.Close()
	for _, pair := range [][2]net.Conn{{c, d}, {d, c}} {
		_ = pair[0].SetWriteDeadline(time.Now().Add(time.Second))
		if _, err := pair[0].Write([]byte("ok")); err != nil {
			t.Fatal(err)
		}
		_ = pair[1].SetReadDeadline(time.Now().Add(time.Second))
		buf := make([]byte, 2)
		if _, err := io.ReadFull(pair[1], buf); err != nil || string(buf) != "ok" {
			t.Fatalf("forward after setup = %q %v", buf, err)
		}
	}
	if err := master.StopForwardByID(id); err != nil {
		t.Fatal(err)
	}
	for _, conn := range []net.Conn{c, d} {
		_ = conn.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := conn.Read(make([]byte, 1)); err == nil {
			t.Fatal("stopped TCP session still readable")
		} else if e, ok := err.(net.Error); ok && e.Timeout() {
			t.Fatal("stopped TCP session remained open")
		}
	}
}
