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
	"net"
	"testing"
	"time"

	"core/jetty_grpc"
)

func TestForwardStopCancelsBothEnds(t *testing.T) {
	for _, side := range []string{"customer", "master"} {
		t.Run(side, func(t *testing.T) {
			customer, master := forwardTestLink(t)
			permitTestForward(t, customer, master)
			f := &Forward{Name: "ctx-test", Info: ForwardInfo{Proto: "udp", LAddr: "127.0.0.1:9", RAddr: forwardTestUDPListenAddr(t)}}
			id, err := customer.StartForward(f)
			if err != nil {
				t.Fatal(err)
			}
			remote, ok := master.GetForwardByID(id)
			if !ok {
				t.Fatal("missing listener")
			}
			defer remote.Stop()
			owner := customer
			if side == "master" {
				owner = master
			}
			if err := owner.StopForwardByID(id); err != nil {
				t.Fatal(err)
			}
			if f.ctx.Err() == nil || remote.ctx.Err() == nil {
				t.Fatal("stop did not cancel both forward contexts")
			}
			if len(customer.snapshotForwards()) != 0 || len(master.snapshotForwards()) != 0 {
				t.Fatal("stop left registered forwards")
			}
			deadline := time.Now().Add(time.Second)
			for {
				c, err := net.ListenPacket("udp4", remote.Info.RAddr)
				if err == nil {
					c.Close()
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("listener not released")
				}
				time.Sleep(time.Millisecond)
			}
		})
	}
}

func TestForwardSetupRollsBack(t *testing.T) {
	for _, scenario := range []string{"tcp-invalid", "udp-invalid", "canceled", "unsupported", "nil"} {
		t.Run(scenario, func(t *testing.T) {
			parent, stop := context.WithCancel(context.Background())
			defer stop()
			info := &Info{ctx: parent, Forwards: make(map[string]*Forward)}
			info.authorized.Store(true)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r := &jetty_grpc.ForwardRequest{Forward: &jetty_grpc.ForwardServer{Proto: "udp", LAddr: "127.0.0.1:9", RAddr: "127.0.0.1:0"}}
			switch scenario {
			case "tcp-invalid":
				r.Forward.Proto = "tcp"
				r.Forward.RAddr = "invalid"
			case "udp-invalid":
				r.Forward.RAddr = "invalid"
			case "canceled":
				cancel()
			case "unsupported":
				r.Forward.Proto = "invalid"
			case "nil":
				r = nil
			}
			// Invalid input must return an error rather than panic.
			defer func() {
				if p := recover(); p != nil {
					t.Errorf("invalid setup panicked: %v", p)
				}
			}()
			_, err := (&jettyControlServer{info: info}).StartForward(ctx, r)
			for _, f := range info.snapshotForwards() {
				defer f.Stop()
			}
			if err == nil {
				t.Error("setup unexpectedly succeeded")
			}
			if len(info.snapshotForwards()) != 0 {
				t.Error("failed setup left a registered forward")
			}
		})
	}
}
