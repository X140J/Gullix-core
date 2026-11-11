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
