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

package tui

import (
	"context"
	"core/core_grpc"
	"fmt"
	"net"
	"strconv"
	"strings"
)

type bashMrg struct {
	ctx    context.Context
	cancel context.CancelFunc
	client core_grpc.CoreEngineClient
}

func (m *bashMrg) DisConnect(name string) error {
	_, err := m.client.DisconnectInfoByName(m.ctx, &core_grpc.GetInfoByNameRequest{Name: name})
	if err != nil {
		return err
	}
	return nil
}

func (m *bashMrg) RemoveConnect(name string) error {
	_, err := m.client.RemoveInfoByName(m.ctx, &core_grpc.GetInfoByNameRequest{Name: name})
	if err != nil {
		return err
	}
	return nil
}

func (m *bashMrg) GetInfoConnections(name string) ([]string, error) {
	infoConnections, err := m.client.GetInfoConnections(m.ctx, &core_grpc.GetInfoByNameRequest{Name: name})
	if err != nil {
		return nil, err
	}
	if infoConnections == nil {
		return nil, fmt.Errorf("Core returned an empty response")
	}

	return infoConnections.List, nil
}

func (m *bashMrg) JettyConnect(form string, to string) error {
	_, err := m.client.JettyConnect(m.ctx, &core_grpc.JettyConnectRequest{From: form, Target: to})
	if err != nil {
		return err
	}
	return nil
}

func (m *bashMrg) SetNewForwardServer(IP string, Proto string, Notice string, Ports []string) error {
	_, err := m.client.SetNewForward(m.ctx, &core_grpc.SetNewForwardRequest{
		IP:     IP,
		Proto:  Proto,
		Ports:  Ports,
		Notice: Notice,
	})
	if err != nil {
		return err
	}

	return nil
}

func (m *bashMrg) StartForwardByName(name string, fName string, Proto string, LAddr string, RAddr string, notice string) error {
	_, err := m.client.StartForwardByName(m.ctx, &core_grpc.StartForwardRequest{
		InfoName: name,
		Forward: &core_grpc.ForwardDTO{
			Name:   fName,
			Notice: notice,
			LAddr:  LAddr,
			RAddr:  RAddr,
			Proto:  Proto,
		},
	})
	if err != nil {
		return err
	}
	return nil
}

func (m *bashMrg) StartTun(name string) error {
	_, err := m.client.StartTunMode(m.ctx, &core_grpc.GetInfoByNameRequest{Name: name})
	if err != nil {
		return err
	}

	return nil
}

func (m *bashMrg) StartRelayConnect(relayPubKey string, toPubKey string) error {
	_, err := m.client.RelayConnect(m.ctx, &core_grpc.RelayConnectRequest{
		RelayPubKey: relayPubKey,
		ToPubKey:    toPubKey,
	})

	return err
}

func (m *bashMrg) StartAutoRelayConnect(toPubKey string) error {
	_, err := m.client.AutoRelayConnect(m.ctx, &core_grpc.AutoRelayRequest{ToPubKey: toPubKey})

	return err
}

func (m *bashMrg) StartReAutoConnect() {
	_, _ = m.client.ReAutoConnect(m.ctx, nil)
}

func isValidAddr(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("Invalid address (expected host:port): %w", err)
	}
	if host == "" {
		return fmt.Errorf("Host cannot be empty")
	}

	// Accept IPs and hostnames; validate each with its relevant parser.
	if net.ParseIP(host) == nil {
		if !isValidHostname(host) {
			return fmt.Errorf("Invalid hostname: %s", host)
		}
	}

	p, err := strconv.Atoi(port)
	if err != nil || p < 1 || p > 65535 {
		return fmt.Errorf("Invalid port: %s", port)
	}
	return nil
}

func isValidHostname(host string) bool {
	if len(host) == 0 || len(host) > 253 {
		return false
	}
	for label := range strings.SplitSeq(host, ".") {
		if len(label) == 0 || len(label) > 63 {
			return false
		}
		for i, r := range label {
			ok := (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') ||
				(r >= '0' && r <= '9') || r == '-'
			if !ok {
				return false
			}
			// Hyphens cannot appear at the beginning or end.
			if r == '-' && (i == 0 || i == len(label)-1) {
				return false
			}
		}
	}
	return true
}
