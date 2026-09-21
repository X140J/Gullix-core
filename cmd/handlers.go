package cmd

import (
	"context"
	"core/core_grpc"
)

type bashMrg struct {
	ctx    context.Context
	cancel context.CancelFunc
	client core_grpc.CoreEngineClient
}

var bash *bashMrg

func (m *bashMrg) DirectConnect(addr string) error {
	_, err := m.client.DirectConnect(m.ctx, &core_grpc.DirectConnectRequest{Addr: addr})
	if err != nil {
		return err
	}
	return nil
}
