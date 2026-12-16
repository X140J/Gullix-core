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
	"core/jetty_grpc"
	"errors"
	"github.com/quic-go/quic-go"
	"net"
	"testing"
	"time"
)

func TestForwardStreamCancellationRemovesWaiter(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	info := &Info{ctx: ctx, Forwards: make(map[string]*Forward), quic: QuicConnection{DataStream: make(map[uint64]*quic.Stream), WaitStream: make(map[uint64]chan *quic.Stream)}}
	info.authorized.Store(true)
	info.setForward("waiting", &Forward{ctx: ctx, relay: true, Info: ForwardInfo{Proto: "udp", LAddr: "127.0.0.1:9"}})
	requestCtx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() {
		_, err := (&jettyControlServer{info: info}).ForwardStream(requestCtx, &jetty_grpc.ForwardStreamRequest{ForwardId: "waiting", StreamID: 42})
		done <- err
	}()
	deadline := time.Now().Add(time.Second)
	for {
		info.mu.Lock()
		n := len(info.quic.WaitStream)
		info.mu.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("request did not start waiting")
		}
		time.Sleep(time.Millisecond)
	}
	stop()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("cancellation error = %v", err)
		}
	case <-time.After(time.Second):
		t.Error("canceled RPC did not stop waiting")
		<-done
	}
	info.mu.Lock()
	defer info.mu.Unlock()
	if len(info.quic.WaitStream) != 0 {
		t.Error("canceled RPC left a stream waiter")
	}
}

func TestForwardUDPContextClosesActiveSession(t *testing.T) {
	customer, master := forwardTestLink(t)
	permitTestForward(t, customer, master)
	echo := forwardTestUDP(t)
	f := &Forward{Info: ForwardInfo{Proto: "udp", LAddr: echo.LocalAddr().String(), RAddr: forwardTestUDPListenAddr(t)}}
	id, err := customer.StartForward(f)
	if err != nil {
		t.Fatal(err)
	}
	remote, _ := master.GetForwardByID(id)
	defer remote.Stop()
	s, sid, err := master.OpenDataStream()
	if err != nil {
		t.Fatal(err)
	}
	defer s.CancelRead(0)
	defer s.CancelWrite(0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := master.grpcClient.ForwardStream(ctx, &jetty_grpc.ForwardStreamRequest{ForwardId: id, StreamID: sid}); err != nil {
		t.Fatal(err)
	}
	if err := writeUdpFrame(s, []byte("before")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	_ = echo.SetReadDeadline(time.Now().Add(time.Second))
	if _, _, err := echo.ReadFromUDP(buf); err != nil {
		t.Fatal(err)
	}
	f.Stop()
	_ = s.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := readUdpFrame(s); err == nil {
		t.Fatal("session unexpectedly returned data")
	} else if e, ok := err.(net.Error); ok && e.Timeout() {
		t.Fatal("forward Stop left UDP session open")
	}
}
