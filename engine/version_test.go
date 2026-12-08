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
	"core/version"
	"crypto/tls"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// TestCoreAPIGetVersion 验证 core_api 的 GetVersion 返回本进程的构建信息。
// 版本事实来源是 core/version，桌面端不应看到另一套字符串。
func TestCoreAPIGetVersion(t *testing.T) {
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	// coreMgr 为 nil 也要能回答：版本只与本二进制有关，不依赖管理器状态。
	core_grpc.RegisterCoreEngineServer(server, &CoreGrpcServer{})
	served := make(chan struct{})
	go func() { defer close(served); _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); listener.Close(); <-served })

	conn, err := grpc.NewClient("passthrough:///core-version-test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	response, err := core_grpc.NewCoreEngineClient(conn).GetVersion(ctx, &core_grpc.NullRequest{})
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
	if response.GetPlatform() != want.Platform || response.GetGo() != want.Go {
		t.Fatalf("build target = %q/%q, want %q/%q", response.GetGo(), response.GetPlatform(), want.Go, want.Platform)
	}
}

// TestCoreAPIGetVersionOverTLSWithPassKey 走真实的 TCP + TLS + PassKey 链路，
// 确认 GetVersion 与其它接口共用同一套鉴权：带对密钥能查到版本，不带则被拒绝。
func TestCoreAPIGetVersionOverTLSWithPassKey(t *testing.T) {
	const passKey = "version-test-key"

	previous := CorePassKey
	CorePassKey = passKey
	defer func() { CorePassKey = previous }()

	// StartGRPCServer 内部自行监听，先用 :0 探一个空闲端口再交给它。
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().String()
	_ = probe.Close()

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	if err := StartGRPCServer(ctx, &wg, nil, addr); err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
		// 核心每次启动都在内存里生成自签证书；客户端与 TUI 一样跳过链校验，靠 PassKey 鉴权。
		InsecureSkipVerify: true,
	})))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := core_grpc.NewCoreEngineClient(conn)

	callCtx, callCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer callCancel()

	authorized, err := client.GetVersion(metadata.AppendToOutgoingContext(callCtx, "x-gullix-key", passKey), &core_grpc.NullRequest{})
	if err != nil {
		t.Fatalf("带密钥调用失败: %v", err)
	}
	if authorized.GetVersion() != version.Version() {
		t.Fatalf("version = %q, want %q", authorized.GetVersion(), version.Version())
	}

	if _, err := client.GetVersion(callCtx, &core_grpc.NullRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("不带密钥应返回 Unauthenticated，实际: %v", err)
	}
}
