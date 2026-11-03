package tui

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"

	pb "core/core_grpc"
	"core/logger"

	"go.uber.org/zap"
	"google.golang.org/grpc"
)

// No core service is needed to exercise the real UI startup/exit path.
type screenTestClient struct {
	pb.CoreEngineClient
}

func (screenTestClient) SubscribeConnect(context.Context, *pb.SubscribeConnectRequest, ...grpc.CallOption) (grpc.ServerStreamingClient[pb.InfoConnected], error) {
	return nil, errors.New("test subscription unavailable")
}

func TestStartTuiClearsScreenOnTerminalError(t *testing.T) {
	// Force MakeRaw to fail after panel setup has already drawn to stdout.
	input, inputWriter, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	defer inputWriter.Close()
	output, outputWriter, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer output.Close()
	previousInput, previousOutput := os.Stdin, os.Stdout
	previousLog, previousSugar := logger.Log, logger.Sugar
	os.Stdin, os.Stdout = input, outputWriter
	logger.Log = zap.NewNop()
	logger.Sugar = logger.Log.Sugar()
	defer func() {
		os.Stdin, os.Stdout = previousInput, previousOutput
		logger.Log, logger.Sugar = previousLog, previousSugar
	}()

	captured := make(chan string, 1)
	go func() {
		data, _ := io.ReadAll(output)
		captured <- string(data)
	}()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err = startTui(ctx, ctx, nil, cancel, screenTestClient{})
	_ = outputWriter.Close()
	text := <-captured
	if err == nil {
		t.Fatal("expected a raw-mode error for pipe input")
	}
	if !strings.Contains(text, "Gullix Console") {
		t.Fatal("test did not reproduce the pre-Run redraw")
	}
	if !strings.HasSuffix(text, "\x1b[2J\x1b[H") {
		t.Fatalf("TUI output was not cleared after shutdown; output suffix: %q", text[max(0, len(text)-120):])
	}
	if strings.Contains(text, "\x1b[3J") {
		t.Fatal("cleanup must not erase terminal scrollback")
	}
}
