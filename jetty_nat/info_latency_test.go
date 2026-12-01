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
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"core/jetty_grpc"

	"github.com/quic-go/quic-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func latencyTestInfo(t *testing.T, interceptor grpc.UnaryServerInterceptor) *Info {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	var options []grpc.ServerOption
	if interceptor != nil {
		options = append(options, grpc.UnaryInterceptor(interceptor))
	}
	server := grpc.NewServer(options...)
	jetty_grpc.RegisterControlServiceServer(server, &jettyControlServer{})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })
	conn, err := grpc.NewClient("passthrough:///latency-test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &Info{grpcClient: jetty_grpc.NewControlServiceClient(conn)}
}

func TestInfoMeasureLatency(t *testing.T) {
	var requests atomic.Int32
	info := latencyTestInfo(t, func(ctx context.Context, req any, rpc *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if rpc.FullMethod != jetty_grpc.ControlService_Test_FullMethodName {
			t.Errorf("unexpected RPC: %s", rpc.FullMethod)
		}
		requests.Add(1)
		return handler(ctx, req)
	})
	latency, err := info.MeasureLatency(context.Background(), time.Second)
	if err != nil || latency < 0 {
		t.Fatalf("expected successful latency, got %s, %v", latency, err)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("expected one real probe request, got %d", got)
	}
	t.Logf("control RPC RTT: %s", latency)
}

func TestInfoMeasureLatencyInvalidInput(t *testing.T) {
	info := latencyTestInfo(t, nil)
	for _, tt := range []struct {
		name    string
		info    *Info
		ctx     context.Context
		timeout time.Duration
	}{
		{"zero timeout", info, context.Background(), 0},
		{"negative timeout", info, context.Background(), -time.Second},
		{"nil peer", nil, context.Background(), time.Second},
		{"uninitialized peer", &Info{}, context.Background(), time.Second},
		{"nil context", info, nil, time.Second},
	} {
		t.Run(tt.name, func(t *testing.T) {
			latency, err := tt.info.MeasureLatency(tt.ctx, tt.timeout)
			if err == nil || latency != 0 {
				t.Fatalf("expected zero latency and error, got %s, %v", latency, err)
			}
		})
	}
}

func TestInfoMeasureLatencyRejectedResponse(t *testing.T) {
	info := latencyTestInfo(t, func(context.Context, any, *grpc.UnaryServerInfo, grpc.UnaryHandler) (any, error) {
		return &jetty_grpc.BaseRespown{Success: false}, nil
	})
	latency, err := info.MeasureLatency(context.Background(), time.Second)
	if err == nil || latency != 0 {
		t.Fatalf("expected rejected response to fail, got %s, %v", latency, err)
	}
}

func TestInfoMeasureLatencyTimeout(t *testing.T) {
	entered := make(chan struct{}, 1)
	info := latencyTestInfo(t, func(ctx context.Context, _ any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		entered <- struct{}{}
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	})
	latency, err := info.MeasureLatency(context.Background(), 200*time.Millisecond)
	if latency != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline error, got %s, %v", latency, err)
	}
	select {
	case <-entered:
	default:
		t.Fatal("probe never reached the remote handler")
	}
}

func TestInfoMeasureLatencyCancellation(t *testing.T) {
	entered := make(chan struct{}, 1)
	info := latencyTestInfo(t, func(ctx context.Context, _ any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		entered <- struct{}{}
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		latency, err := info.MeasureLatency(ctx, 3*time.Second)
		if latency != 0 {
			t.Errorf("failed probe returned latency %s", latency)
		}
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("probe never reached the remote handler")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected cancellation, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("probe ignored cancellation")
	}
}

func TestInfoMeasureLatencyRPCError(t *testing.T) {
	info := latencyTestInfo(t, func(context.Context, any, *grpc.UnaryServerInfo, grpc.UnaryHandler) (any, error) {
		return nil, status.Error(codes.Unavailable, "peer unavailable")
	})
	latency, err := info.MeasureLatency(context.Background(), time.Second)
	if latency != 0 || status.Code(err) != codes.Unavailable {
		t.Fatalf("expected preserved RPC error, got %s, %v", latency, err)
	}
}

// Use actual UDP sockets and QUIC streams for the control RPC transport.
type latencyQUICListener struct {
	conn   *quic.Conn
	ctx    context.Context
	cancel context.CancelFunc
}

func (l *latencyQUICListener) Accept() (net.Conn, error) {
	stream, err := l.conn.AcceptStream(l.ctx)
	if err != nil {
		return nil, err
	}
	return &QuicStreamConn{Stream: stream, Session: l.conn}, nil
}

func (l *latencyQUICListener) Close() error   { l.cancel(); return nil }
func (l *latencyQUICListener) Addr() net.Addr { return l.conn.LocalAddr() }

func TestInfoMeasureLatencyOverQUIC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tlsConfig, err := GenTLSConfig()
	if err != nil {
		t.Fatal(err)
	}
	listener, err := quic.ListenAddr("127.0.0.1:0", tlsConfig, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	client, err := quic.DialAddr(ctx, listener.Addr().String(), tlsConfig, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseWithError(0, "test complete")
	remote, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer remote.CloseWithError(0, "test complete")
	serverCtx, stop := context.WithCancel(ctx)
	defer stop()
	server := grpc.NewServer()
	jetty_grpc.RegisterControlServiceServer(server, &jettyControlServer{})
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = server.Serve(&latencyQUICListener{conn: remote, ctx: serverCtx, cancel: stop})
	}()
	defer func() { server.Stop(); <-serveDone }()
	cc, err := grpc.NewClient("passthrough:///quic-latency-test",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			stream, err := client.OpenStreamSync(ctx)
			if err != nil {
				return nil, err
			}
			return &QuicStreamConn{Stream: stream, Session: client}, nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	info := &Info{grpcClient: jetty_grpc.NewControlServiceClient(cc), quic: QuicConnection{Conn: client}}
	latency, err := info.MeasureLatency(ctx, time.Second)
	if err != nil || latency < 0 {
		t.Fatalf("QUIC probe: %s, %v", latency, err)
	}
	t.Logf("real QUIC control RPC RTT: %s", latency)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if _, err := info.MeasureLatency(ctx, time.Second); err != nil {
				t.Errorf("concurrent probe: %v", err)
			}
		})
	}
	wg.Wait()
}
