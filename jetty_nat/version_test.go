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
	"core/version"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// TestJettyAPIGetVersion 验证 jetty_api（ControlService）的 GetVersion
// 已注册进服务描述并且返回与 core/version 一致的构建信息。
// 对端节点通过已有的控制连接就能查询，不需要额外端口或鉴权流程。
func TestJettyAPIGetVersion(t *testing.T) {
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	// GetVersion 不读取节点管理器里的运行时状态，空节点对象即可回答。
	jetty_grpc.RegisterControlServiceServer(server, &jettyControlServer{})
	served := make(chan struct{})
	go func() { defer close(served); _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); listener.Close(); <-served })

	conn, err := grpc.NewClient("passthrough:///jetty-version-test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	response, err := jetty_grpc.NewControlServiceClient(conn).GetVersion(ctx, &jetty_grpc.Null{})
	if err != nil {
		t.Fatal(err)
	}

	want := version.Current()
	if response.GetVersion() != want.Version {
		t.Fatalf("version = %q, want %q", response.GetVersion(), want.Version)
	}
	if response.GetCommit() != want.Commit {
		t.Fatalf("commit = %q, want %q", response.GetCommit(), want.Commit)
	}
	if response.GetGo() != want.Go || response.GetPlatform() != want.Platform {
		t.Fatalf("build target = %q/%q, want %q/%q", response.GetGo(), response.GetPlatform(), want.Go, want.Platform)
	}
}
