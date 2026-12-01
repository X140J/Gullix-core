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
	"sort"
	"sync"
	"time"

	"core/jetty_grpc"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	connectionMapTimeout         = 4 * time.Second
	connectionMapMaxHops  uint32 = 4
	connectionMapMaxNodes uint32 = 64
)

type connectionMapPeer struct {
	key    string
	client jetty_grpc.ControlServiceClient
}

func (m *NatInfoManager) connectionMapSnapshot() (*jetty_grpc.List, []connectionMapPeer) {
	row := &jetty_grpc.List{}
	var neighbors []connectionMapPeer
	for _, peer := range m.GetAllConnections() {
		if peer == nil {
			continue
		}
		peer.mu.Lock()
		key, client, via, relayed := peer.PublicKey, peer.grpcClient, peer.relayPubKey, peer.isRelay
		live := peer.Status == Online && (peer.quic.Conn == nil || peer.quic.Conn.Context().Err() == nil)
		peer.mu.Unlock()
		if !live || key == "" || key == m.Config.Key.PublicKey {
			continue
		}
		row.List = append(row.List, key)
		neighbors = append(neighbors, connectionMapPeer{key, client})
		if relayed {
			row.RelayedPeers = append(row.RelayedPeers, key)
			if via != "" {
				if row.Relay == nil {
					row.Relay = make(map[string]string)
				}
				row.Relay[key] = via
			}
		}
	}
	sort.Strings(row.List)
	sort.Strings(row.RelayedPeers)
	sort.Slice(neighbors, func(i, j int) bool { return neighbors[i].key < neighbors[j].key })
	for _, session := range m.activeRelaySessions() {
		row.RelaySessions = append(row.RelaySessions, &jetty_grpc.RelaySession{
			SourcePubKey: session.source, TargetPubKey: session.target,
			SourceForwardId: session.sourceLeg.UUID, TargetForwardId: session.targetLeg.UUID,
		})
	}
	return row, neighbors
}

func (j *jettyControlServer) GetConnectionMap(ctx context.Context, req *jetty_grpc.GetConnectionMapRequest) (*jetty_grpc.GetConnectionMapRespown, error) {
	m := GetManager()
	if m == nil || m.Config == nil {
		return nil, status.Error(codes.Unavailable, "节点管理器未初始化")
	}
	if !m.currentOnlinePeer(j.info) {
		return nil, status.Error(codes.PermissionDenied, "连接图查询需要在线节点")
	}
	return m.getConnectionMap(ctx, req, j.info.GetPubKey())
}

// GetConnectionMap queries the topology from this node without a remote caller.
func (m *NatInfoManager) GetConnectionMap(ctx context.Context) (*jetty_grpc.GetConnectionMapRespown, error) {
	return m.getConnectionMap(ctx, nil, "")
}

func (m *NatInfoManager) getConnectionMap(ctx context.Context, req *jetty_grpc.GetConnectionMapRequest, caller string) (*jetty_grpc.GetConnectionMapRespown, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	if len(req.GetVisited()) > int(connectionMapMaxHops)+1 {
		return nil, status.Error(codes.InvalidArgument, "连接图访问路径过长")
	}
	ctx, cancel := context.WithTimeout(ctx, connectionMapTimeout)
	defer cancel()
	key := m.Config.Key.PublicKey
	row, neighbors := m.connectionMapSnapshot()
	result := &jetty_grpc.GetConnectionMapRespown{Map: map[string]*jetty_grpc.List{key: row}}
	hops, budget := uint32(2), uint32(32)
	if req != nil && req.RemainingHops != nil {
		hops = min(req.GetRemainingHops(), connectionMapMaxHops)
	}
	if req != nil && req.NodeBudget != nil {
		budget = min(max(1, req.GetNodeBudget()), connectionMapMaxNodes)
	}
	visited := append([]string(nil), req.GetVisited()...)
	seen := make(map[string]bool, len(visited)+2)
	for _, node := range visited {
		seen[node] = true
	}
	// Keep the original caller out of descendant queries as well as the first hop.
	if caller != "" && !seen[caller] {
		visited = append(visited, caller)
		seen[caller] = true
	}
	visited = append(visited, key)
	seen[key] = true
	var branches []connectionMapPeer
	for _, peer := range neighbors {
		if seen[peer.key] {
			continue
		}
		if hops == 0 || budget == 1 || peer.client == nil || len(branches) >= int(budget-1) {
			result.Partial = true
			continue
		}
		branches = append(branches, peer)
	}
	// Split the remaining budget among branches to bound the total work across cycles.
	type branchResult struct {
		response  *jetty_grpc.GetConnectionMapRespown
		allowance uint32
	}
	replies := make([]branchResult, len(branches))
	var workers sync.WaitGroup
	remaining := budget - 1
	for i, peer := range branches {
		allowance := remaining / uint32(len(branches)-i)
		remaining -= allowance
		request := &jetty_grpc.GetConnectionMapRequest{
			RemainingHops: new(hops - 1), NodeBudget: &allowance, Visited: append([]string(nil), visited...),
		}
		workers.Go(func() {
			childCtx, stop := context.WithTimeout(ctx, 2*time.Second)
			defer stop()
			response, err := peer.client.GetConnectionMap(childCtx, request)
			if err == nil {
				replies[i] = branchResult{response: response, allowance: allowance}
			}
		})
	}
	workers.Wait()
	for i, peer := range branches {
		response, allowance := replies[i].response, replies[i].allowance
		if response.GetMap()[peer.key] == nil || len(response.GetMap()) > int(allowance) {
			result.Partial = true
			continue
		}
		result.Partial = result.Partial || response.GetPartial()
		for node, links := range response.GetMap() {
			if node != "" && links != nil && !seen[node] && result.Map[node] == nil {
				result.Map[node] = links
			}
		}
	}
	return result, nil
}
