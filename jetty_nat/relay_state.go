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
	"sort"

	"core/jetty_grpc"
)

// relayPath identifies a single end-to-end QUIC connection.
type relayPath struct {
	peer, via string
	forward   *Forward
	ready     chan *Info
}

type relayIngress struct {
	manager   *NatInfoManager
	peer, via string
	ready     chan *Info
}

func relayAddressKey(addr net.Addr) string {
	if udp, ok := addr.(*net.UDPAddr); ok && udp.IP.To4() != nil {
		return (&net.UDPAddr{IP: udp.IP.To4(), Port: udp.Port}).String()
	}
	return addr.String()
}

func (i *relayIngress) register(addr net.Addr, forward *Forward) func() {
	path := &relayPath{peer: i.peer, via: i.via, forward: forward, ready: i.ready}
	key := relayAddressKey(addr)
	m := i.manager
	m.relayMu.Lock()
	if m.relayIngress == nil {
		m.relayIngress = make(map[string]*relayPath)
	}
	m.relayIngress[key] = path
	m.relayMu.Unlock()
	return func() {
		m.relayMu.Lock()
		if m.relayIngress[key] == path {
			delete(m.relayIngress, key)
		}
		m.relayMu.Unlock()
	}
}

func (m *NatInfoManager) currentOnlinePeer(peer *Info) bool {
	if peer == nil {
		return false
	}
	current, ok := m.GetInfoByPubKey(peer.GetPubKey())
	return ok && current == peer && peer.GetStatus() == Online &&
		(peer.quic.Conn == nil || peer.quic.Conn.Context().Err() == nil)
}

func (m *NatInfoManager) connectThroughRelay(ctx context.Context, target string, relay *Info, requireDirect bool) error {
	ingress := &relayIngress{manager: m, peer: target, via: relay.GetPubKey(), ready: make(chan *Info, 1)}
	forward := &Forward{Name: "relay-" + target, relay: true, Info: ForwardInfo{
		LAddr: "127.0.0.1:" + m.Config.Common.ListenPort, RAddr: "127.0.0.1:0", Proto: "udp",
	}, relayIngress: ingress}
	uid, err := relay.startForward(ctx, forward)
	if err != nil {
		return err
	}
	response, err := relay.grpcClient.ToRelayRequest(ctx, &jetty_grpc.RelayRequest{
		ForwardId: uid, ToPubKey: target, FromPubKey: m.Config.Key.PublicKey, RequireDirect: requireDirect,
	})
	if err == nil && !response.GetSuccess() {
		err = errors.New("中继未确认连接")
	}
	if err == nil {
		select {
		case peer := <-ingress.ready:
			if m.currentOnlinePeer(peer) && forward.context().Err() == nil {
				return nil
			}
			err = errors.New("中继连接已关闭或被替换")
		case <-forward.context().Done():
			err = forward.context().Err()
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	relay.stopRemoteForward(uid)
	if requireDirect && ctx.Err() == nil {
		if current, ok := m.GetInfoByPubKey(target); ok && directOnlinePeer(current) {
			return nil
		}
	}
	return err
}

type relaySession struct {
	source, target       string
	sourceLeg, targetLeg *Forward
}

func (m *NatInfoManager) recordRelaySession(s relaySession) bool {
	m.relayMu.Lock()
	defer m.relayMu.Unlock()
	if !s.active() {
		return false
	}
	if m.relaySessions == nil {
		m.relaySessions = make(map[*Forward]relaySession)
	}
	m.relaySessions[s.targetLeg] = s
	return true
}

func (s relaySession) active() bool {
	return s.sourceLeg.context().Err() == nil && s.targetLeg.context().Err() == nil
}

func (m *NatInfoManager) forgetRelaySession(f *Forward) {
	m.relayMu.Lock()
	delete(m.relaySessions, f)
	m.relayMu.Unlock()
}

func (m *NatInfoManager) activeRelaySessions() []relaySession {
	m.relayMu.Lock()
	var sessions []relaySession
	for _, s := range m.relaySessions {
		if s.active() {
			sessions = append(sessions, s)
		}
	}
	m.relayMu.Unlock()
	sort.Slice(sessions, func(i, j int) bool { return sessions[i].targetLeg.UUID < sessions[j].targetLeg.UUID })
	return sessions
}
