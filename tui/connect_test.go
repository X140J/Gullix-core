package tui

import (
	"context"
	"core/core_grpc"
	"errors"
	"google.golang.org/grpc"
	"strings"
	"testing"
)

type connectClient struct {
	core_grpc.CoreEngineClient
	target   string
	response *core_grpc.BaseResponse
	err      error
}

func (c *connectClient) Connect(ctx context.Context, r *core_grpc.ConnectRequest, _ ...grpc.CallOption) (*core_grpc.BaseResponse, error) {
	c.target = r.Target
	return c.response, c.err
}
func TestConnectCommandUsesUnifiedRPC(t *testing.T) {
	for _, target := range []string{"127.0.0.1:5502", strings.Repeat("ab", 32)} {
		client := &connectClient{response: &core_grpc.BaseResponse{Success: true}}
		manager := &bashMrg{ctx: context.Background(), client: client}
		if err := manager.Connect(target); err != nil {
			t.Fatal(err)
		}
		if client.target != target {
			t.Fatalf("target=%q", client.target)
		}
	}
}
func TestConnectCommandRejectsFailedAcknowledgement(t *testing.T) {
	cause := errors.New("RPC failed")
	for _, tt := range []struct {
		response *core_grpc.BaseResponse
		err      error
	}{{nil, nil}, {&core_grpc.BaseResponse{Success: false, Message: "not connected"}, nil}, {nil, cause}} {
		manager := &bashMrg{ctx: context.Background(), client: &connectClient{response: tt.response, err: tt.err}}
		if err := manager.Connect("127.0.0.1:5502"); err == nil {
			t.Error("unsuccessful RPC reported success")
		}
	}
}
