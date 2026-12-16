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
	"google.golang.org/grpc"
	"testing"
	"time"
)

type delayedForwardReply struct {
	jetty_grpc.ControlServiceClient
	created chan string
}

func (c *delayedForwardReply) StartForward(ctx context.Context, r *jetty_grpc.ForwardRequest, opts ...grpc.CallOption) (*jetty_grpc.ForwardRespown, error) {
	response, err := c.ControlServiceClient.StartForward(ctx, r, opts...)
	if err != nil {
		return nil, err
	}
	c.created <- string(response.ForwardId)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestForwardLostCreateReplyRollsBackRemote(t *testing.T) {
	customer, master := forwardTestLink(t)
	permitTestForward(t, customer, master)
	delayed := &delayedForwardReply{ControlServiceClient: customer.grpcClient, created: make(chan string, 1)}
	customer.grpcClient = delayed
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	listenAddr := forwardTestUDPListenAddr(t)
	go func() {
		_, err := customer.startForward(ctx, &Forward{Info: ForwardInfo{Proto: "udp", RAddr: listenAddr, LAddr: "127.0.0.1:9"}})
		done <- err
	}()
	select {
	case <-delayed.created:
	case <-time.After(time.Second):
		t.Fatal("remote listener not created")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v", err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("rollback did not finish")
	}
	if len(customer.snapshotForwards()) != 0 || len(master.snapshotForwards()) != 0 {
		t.Fatal("lost reply left a registered forward")
	}
}

func TestForwardPeerDisconnectCancelsLifecycle(t *testing.T) {
	customer, master := forwardTestLink(t)
	permitTestForward(t, customer, master)
	nodeCtx, cancel := context.WithCancel(customer.ctx)
	defer cancel()
	customer.ctx = nodeCtx
	customer.cancel = cancel
	f := &Forward{Info: ForwardInfo{Proto: "udp", RAddr: forwardTestUDPListenAddr(t), LAddr: "127.0.0.1:9"}}
	id, err := customer.StartForward(f)
	if err != nil {
		t.Fatal(err)
	}
	remote, _ := master.GetForwardByID(id)
	defer remote.Stop()
	done := make(chan struct{})
	go func() { customer.watchConn(customer.quic.Conn); close(done) }()
	_ = customer.quic.Conn.CloseWithError(0, "disconnect test")
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("watcher did not exit")
	}
	if f.ctx.Err() == nil || nodeCtx.Err() == nil {
		t.Fatal("disconnect left lifecycle active")
	}
	if len(customer.snapshotForwards()) != 0 {
		t.Fatal("disconnect left forwards")
	}
}
