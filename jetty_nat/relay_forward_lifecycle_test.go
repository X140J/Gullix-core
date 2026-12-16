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
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
)

type relayIncomingAck struct {
	jetty_grpc.ControlServiceClient
}

func (c *relayIncomingAck) RelayConnectIncoming(context.Context, *jetty_grpc.RelayConnectIncomingRequest, ...grpc.CallOption) (*jetty_grpc.BaseRespown, error) {
	return &jetty_grpc.BaseRespown{Success: true}, nil
}

func TestRelayForwardLegsStopTogether(t *testing.T) {
	for _, side := range []string{"source", "target"} {
		t.Run(side, func(t *testing.T) {
			m := pubKeyTestManager(t)
			source, relaySource := forwardTestLink(t)
			relayTarget, target := forwardTestLink(t)
			sourceKey, targetKey := strings.Repeat("ab", 32), strings.Repeat("cd", 32)
			relayTarget.PublicKey = targetKey
			relaySource.PublicKey = sourceKey
			relayTarget.grpcClient = &relayIncomingAck{relayTarget.grpcClient}
			m.jetty[sourceKey] = relaySource
			m.jetty[targetKey] = relayTarget
			f := &Forward{relay: true, Info: ForwardInfo{Proto: "udp", LAddr: "127.0.0.1:9", RAddr: "127.0.0.1:0"}}
			id, err := source.StartForward(f)
			if err != nil {
				t.Fatal(err)
			}
			first, _ := relaySource.GetForwardByID(id)
			defer first.Stop()
			if _, err := (&jettyControlServer{info: relaySource}).ToRelayRequest(context.Background(), &jetty_grpc.RelayRequest{ForwardId: id, ToPubKey: targetKey, RequireDirect: true}); err != nil {
				t.Fatal(err)
			}
			second := target.snapshotForwards()[0]
			defer second.Stop()
			row, _ := m.connectionMapSnapshot()
			sessions := row.GetRelaySessions()
			if len(sessions) != 1 || sessions[0].GetSourcePubKey() != sourceKey || sessions[0].GetTargetPubKey() != targetKey || sessions[0].GetSourceForwardId() != id || sessions[0].GetTargetForwardId() != second.UUID {
				t.Fatalf("unexpected relay sessions: %v", sessions)
			}
			if side == "source" {
				err = source.StopForwardByID(id)
			} else {
				err = target.StopForwardByID(second.UUID)
			}
			if err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(4 * time.Second)
			for {
				active := 0
				for _, peer := range []*Info{source, relaySource, relayTarget, target} {
					active += len(peer.snapshotForwards())
				}
				if active == 0 && len(m.activeRelaySessions()) == 0 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("stopping %s left %d relay forward records", side, active)
				}
				time.Sleep(time.Millisecond)
			}
		})
	}
}

func TestForwardTCPDestinationFailureKeepsListener(t *testing.T) {
	customer, master := forwardTestLink(t)
	reserved, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	permitTestForward(t, customer, master)
	address := reserved.Addr().String()
	listen := forwardTestListenAddr(t)
	reserved.Close()
	f := &Forward{Info: ForwardInfo{Proto: "tcp", LAddr: address, RAddr: listen}}
	id, err := customer.StartForward(f)
	if err != nil {
		t.Fatal(err)
	}
	remote, _ := master.GetForwardByID(id)
	defer remote.Stop()
	client, err := net.DialTimeout("tcp", f.Info.RAddr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	client.SetReadDeadline(time.Now().Add(time.Second))
	client.Read(make([]byte, 1))
	if remote.ctx.Err() != nil {
		t.Fatal("single destination failure disabled entire forward")
	}
	ln, err := net.Listen("tcp4", address)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err == nil {
			accepted <- c
		}
	}()
	retry, err := net.DialTimeout("tcp", f.Info.RAddr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer retry.Close()
	select {
	case conn := <-accepted:
		conn.Close()
	case <-time.After(time.Second):
		t.Fatal("listener did not recover after destination became available")
	}
}
