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
	"testing"
	"time"
)

func TestForwardNodeCancellationRemovesTargetRegistration(t *testing.T) {
	customer, master := forwardTestLink(t)
	permitTestForward(t, customer, master)
	nodeCtx, cancel := context.WithCancel(customer.ctx)
	defer cancel()
	customer.ctx = nodeCtx
	f := &Forward{Info: ForwardInfo{Proto: "udp", LAddr: "127.0.0.1:9", RAddr: forwardTestUDPListenAddr(t)}}
	id, err := customer.StartForward(f)
	if err != nil {
		t.Fatal(err)
	}
	remote, _ := master.GetForwardByID(id)
	defer remote.Stop()
	cancel()
	deadline := time.Now().Add(time.Second)
	for len(customer.snapshotForwards()) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("parent cancellation left canceled target forward registered")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestForwardStopAtCancellationRecordLimitStillStops(t *testing.T) {
	customer, master := forwardTestLink(t)
	permitTestForward(t, customer, master)
	f := &Forward{Info: ForwardInfo{Proto: "udp", LAddr: "127.0.0.1:9", RAddr: forwardTestUDPListenAddr(t)}}
	id, err := customer.StartForward(f)
	if err != nil {
		t.Fatal(err)
	}
	remote, _ := master.GetForwardByID(id)
	defer remote.Stop()
	master.forwardSetupMu.Lock()
	master.stoppedForwards = make(map[string]time.Time)
	for n := range 4096 {
		master.stoppedForwards[time.Unix(int64(n), 0).String()] = time.Now().Add(time.Minute)
	}
	master.forwardSetupMu.Unlock()
	if _, err := (&jettyControlServer{info: master}).StopForward(context.Background(), &jetty_grpc.ForwardRespown{ForwardId: []byte(id)}); err != nil {
		t.Fatal(err)
	}
	if remote.ctx.Err() == nil {
		t.Fatal("record limit prevented cancellation")
	}
}
