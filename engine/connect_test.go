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

package engine

import (
	"context"
	"core/core_grpc"
	JettyNat "core/jetty_nat"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"net"
	"strings"
	"testing"
	"time"
)

func TestConnectRPCUsesUnifiedManager(t *testing.T) {
	key := strings.Repeat("ab", 32)
	manager := &JettyNat.NatInfoManager{Ctx: context.Background(), Config: &JettyNat.AppConfig{Key: JettyNat.KeyConfig{PublicKey: key}}}
	lis := bufconn.Listen(1024 * 1024)
	defer lis.Close()
	server := grpc.NewServer()
	defer server.Stop()
	core_grpc.RegisterCoreEngineServer(server, &CoreGrpcServer{coreMgr: manager})
	go server.Serve(lis)
	clientConn, err := grpc.NewClient("passthrough:///connect-test", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	defer clientConn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	client := core_grpc.NewCoreEngineClient(clientConn)
	response, err := client.Connect(ctx, &core_grpc.ConnectRequest{Target: key})
	if err == nil || !strings.Contains(err.Error(), "不能连接自己") {
		t.Fatalf("self key response=%v err=%v", response, err)
	}
	if _, err := client.Connect(ctx, &core_grpc.ConnectRequest{Target: "bad-input"}); err == nil {
		t.Fatal("invalid target accepted")
	}
}
