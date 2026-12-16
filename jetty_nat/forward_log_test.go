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
	"strings"
	"testing"

	"core/logger"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestForwardStartupLogsIdentifyBothEnds(t *testing.T) {
	core, logs := observer.New(zapcore.InfoLevel)
	previous := logger.Sugar
	logger.Sugar = zap.New(core).Sugar()
	t.Cleanup(func() { logger.Sugar = previous })
	customer, master := forwardTestLink(t)
	permitTestForward(t, customer, master)
	customer.Name = "listener-node"
	master.Name = "destination-node"

	destination := forwardTestUDP(t).LocalAddr().String()
	id, err := customer.StartForward(&Forward{
		Name: "web", Info: ForwardInfo{Proto: "udp", LAddr: destination, RAddr: forwardTestUDPListenAddr(t)},
	})
	if err != nil {
		t.Fatal(err)
	}
	f, ok := master.GetForwardByID(id)
	if !ok {
		t.Fatal("forward was not registered")
	}
	t.Cleanup(f.Stop)

	for _, want := range []struct {
		role, peer, listenSide, destinationSide string
	}{
		{"监听端", "destination-node", "本端", "对端"},
		{"目标端", "listener-node", "对端", "本端"},
	} {
		found := false
		for _, entry := range logs.All() {
			if !strings.Contains(entry.Message, "[Forward][UDP]["+want.role+"] 已启用") {
				continue
			}
			found = true
			for _, field := range []string{
				`名称="web"`, `对端="` + want.peer + `"`, `ID="` + id + `"`,
				"监听(" + want.listenSide + ")=", "目标(" + want.destinationSide + ")=" + destination,
			} {
				if !strings.Contains(entry.Message, field) {
					t.Errorf("%s log missing %q: %s", want.role, field, entry.Message)
				}
			}
		}
		if !found {
			t.Errorf("missing identifiable startup log for %s; got %v", want.role, logs.All())
		}
	}
}

func TestForwardStartFailureLogIncludesRouteAndCause(t *testing.T) {
	core, logs := observer.New(zapcore.ErrorLevel)
	previous := logger.Sugar
	logger.Sugar = zap.New(core).Sugar()
	t.Cleanup(func() { logger.Sugar = previous })
	customer, master := forwardTestLink(t)
	permitTestForward(t, customer, master)
	customer.Name = "listener-node"
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := customer.startForward(ctx, &Forward{
		Name: "web", Info: ForwardInfo{Proto: "tcp", LAddr: "127.0.0.1:8080", RAddr: "127.0.0.1:9000"},
	})
	if err == nil {
		t.Fatal("canceled request unexpectedly succeeded")
	}
	for _, entry := range logs.All() {
		if strings.Contains(entry.Message, "[Forward][TCP][目标端] 启用失败") {
			for _, want := range []string{`名称="web"`, `对端="listener-node"`, "监听(对端)=127.0.0.1:9000", "目标(本端)=127.0.0.1:8080", err.Error()} {
				if !strings.Contains(entry.Message, want) {
					t.Errorf("failure log missing %q: %s", want, entry.Message)
				}
			}
			return
		}
	}
	t.Fatalf("missing contextual failure log: %v", logs.All())
}
