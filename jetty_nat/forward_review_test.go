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
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"

	"core/jetty_grpc"
	"google.golang.org/grpc"
)

func TestForwardTCPHalfClosePreservesResponse(t *testing.T) {
	customer, master := forwardTestLink(t)
	permitTestForward(t, customer, master)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	payload := bytes.Repeat([]byte("response-data"), 32768)
	serverDone := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			serverDone <- err
			return
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(3 * time.Second))
		_, err = io.ReadAll(c)
		if err == nil {
			_, err = c.Write(payload)
		}
		serverDone <- err
	}()
	f := &Forward{Info: ForwardInfo{Proto: "tcp", LAddr: ln.Addr().String(), RAddr: forwardTestListenAddr(t)}}
	id, err := customer.StartForward(f)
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
	_ = c.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err = c.Write([]byte("request")); err != nil {
		t.Fatal(err)
	}
	if err = c.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	got, readErr := io.ReadAll(c)
	if !bytes.Equal(got, payload) || readErr != nil {
		t.Errorf("response truncated: received %d of %d bytes: %v", len(got), len(payload), readErr)
	}
	if err := <-serverDone; err != nil {
		t.Errorf("destination: %v", err)
	}
}

type forwardDuringCreate struct {
	jetty_grpc.ControlServiceClient
	customer *Info
	master   *Info
	stop     bool
	t        *testing.T
}

func (c *forwardDuringCreate) StartForward(ctx context.Context, r *jetty_grpc.ForwardRequest, opts ...grpc.CallOption) (*jetty_grpc.ForwardRespown, error) {
	response, err := c.ControlServiceClient.StartForward(ctx, r, opts...)
	if err != nil {
		return nil, err
	}
	if c.stop {
		_, err = (&jettyControlServer{info: c.customer}).StopForward(ctx, &jetty_grpc.ForwardRespown{ForwardId: response.ForwardId})
	} else {
		s, sid, openErr := c.master.OpenDataStream()
		if openErr != nil {
			return nil, openErr
		}
		defer abortDataStream(s)
		_, err = c.master.grpcClient.ForwardStream(ctx, &jetty_grpc.ForwardStreamRequest{ForwardId: string(response.ForwardId), StreamID: sid})
		if err != nil {
			c.t.Errorf("traffic during create rejected: %v", err)
		}
	}
	return response, err
}
func TestForwardAcceptsTrafficBeforeCreateReply(t *testing.T) {
	customer, master := forwardTestLink(t)
	permitTestForward(t, customer, master)
	echo := forwardTestUDP(t)
	customer.grpcClient = &forwardDuringCreate{ControlServiceClient: customer.grpcClient, customer: customer, master: master, t: t}
	id, err := customer.StartForward(&Forward{Info: ForwardInfo{Proto: "udp", LAddr: echo.LocalAddr().String(), RAddr: forwardTestUDPListenAddr(t)}})
	if err != nil {
		t.Fatal(err)
	}
	remote, _ := master.GetForwardByID(id)
	defer remote.Stop()
}
func TestForwardReverseStopBeforeCreateReply(t *testing.T) {
	customer, master := forwardTestLink(t)
	permitTestForward(t, customer, master)
	customer.grpcClient = &forwardDuringCreate{ControlServiceClient: customer.grpcClient, customer: customer, master: master, stop: true, t: t}
	_, err := customer.StartForward(&Forward{Info: ForwardInfo{Proto: "udp", LAddr: "127.0.0.1:9", RAddr: forwardTestUDPListenAddr(t)}})
	if err == nil {
		t.Error("create published a forward canceled by reverse Stop")
	}
	if len(customer.snapshotForwards()) != 0 || len(master.snapshotForwards()) != 0 {
		t.Error("reverse Stop left forward records")
	}
}
