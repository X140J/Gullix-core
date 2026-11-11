package tui

import (
	"context"
	"core/core_grpc"
	"fmt"
	"time"
)

func (m *bashMrg) Connect(target string) error {
	ctx, cancel := context.WithTimeout(m.ctx, 90*time.Second)
	defer cancel()
	response, err := m.client.Connect(ctx, &core_grpc.ConnectRequest{Target: target})
	if err != nil {
		return err
	}
	if response == nil {
		return fmt.Errorf("Core returned an empty connection response")
	}
	if !response.Success {
		return fmt.Errorf("Connection rejected: %s", response.Message)
	}
	return nil
}
