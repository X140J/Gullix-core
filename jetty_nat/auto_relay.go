package JettyNat

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"sort"
	"sync"
	"time"

	"core/jetty_grpc"
)

const relayProbeTimeout = 3 * time.Second
const relayConnectTimeout = 20 * time.Second

// AutoRelayConnect 选择两段实时 RTT 之和最小的一层中继，失败后依次回退。
// 只使用已在线的直连邻居，且中继必须已直连目标；已有在线目标则直接成功。
// 取消由管理器 Ctx 控制；探测和每次连接均有独立超时。
func (m *NatInfoManager) AutoRelayConnect(pubKey string) error {
	if m == nil || m.Config == nil || m.Ctx == nil {
		return errors.New("自动中继：管理器未初始化")
	}
	return m.autoRelayConnect(m.Ctx, pubKey, probeRelay, m.connectAutoRelay)
}

func (m *NatInfoManager) autoRelayConnect(ctx context.Context, pubKey string,
	probe func(context.Context, *Info, string) (time.Duration, error),
	connect func(context.Context, string, *Info) error) error {
	key, err := hex.DecodeString(pubKey)
	if err != nil || len(key) != ed25519.PublicKeySize {
		return errors.New("自动中继：目标必须是 Ed25519 十六进制公钥")
	}
	if pubKey == m.Config.Key.PublicKey {
		return errors.New("自动中继：不能连接自己")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if target, ok := m.GetInfoByPubKey(pubKey); ok && target != nil && target.GetStatus() == "Online" {
		return nil
	}
	type candidate struct {
		peer *Info
		rtt  time.Duration
	}
	var candidates []candidate
	var mu sync.Mutex
	var wg sync.WaitGroup
	// 限制同时探测的数量，避免节点较多时突发大量 RPC。
	slots := make(chan struct{}, 8)
	for _, peer := range m.GetAllConnections() {
		if !directOnlinePeer(peer) || peer.GetPubKey() == pubKey || peer.GetPubKey() == m.Config.Key.PublicKey {
			continue
		}
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return ctx.Err()
		}
		wg.Go(func() {
			defer func() { <-slots }()
			probeCtx, cancel := context.WithTimeout(ctx, relayProbeTimeout)
			defer cancel()
			rtt, err := probe(probeCtx, peer, pubKey)
			if err != nil || rtt < 0 {
				return
			}
			mu.Lock()
			candidates = append(candidates, candidate{peer, rtt})
			mu.Unlock()
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return err
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].rtt == candidates[j].rtt {
			return candidates[i].peer.GetPubKey() < candidates[j].peer.GetPubKey()
		}
		return candidates[i].rtt < candidates[j].rtt
	})
	if len(candidates) == 0 {
		return errors.New("自动中继：没有同时直连本机和目标的可用中继")
	}
	var failures []error
	for _, item := range candidates {
		if err := ctx.Err(); err != nil {
			return err
		}
		attemptCtx, cancel := context.WithTimeout(ctx, relayConnectTimeout)
		err := connect(attemptCtx, pubKey, item.peer)
		cancel()
		if err == nil {
			return nil
		}
		failures = append(failures, fmt.Errorf("中继 %s: %w", item.peer.GetPubKey(), err))
	}
	return fmt.Errorf("自动中继：所有候选连接失败: %w", errors.Join(failures...))
}

func directOnlinePeer(peer *Info) bool {
	if peer == nil {
		return false
	}
	peer.mu.Lock()
	defer peer.mu.Unlock()
	return peer.Status == "Online" && !peer.isRelay && peer.grpcClient != nil
}

// probeRelay 分别测量两段 RTT，不把中继测量目标所花的等待时间计入第一段。
func probeRelay(ctx context.Context, peer *Info, target string) (time.Duration, error) {
	localRTT, err := peer.MeasureLatency(ctx, relayProbeTimeout)
	if err != nil {
		return 0, err
	}
	peer.mu.Lock()
	client := peer.grpcClient
	peer.mu.Unlock()
	response, err := client.AutoRelayConnect(ctx, &jetty_grpc.AutoRelayConnectRequest{ToPubKey: target})
	if err != nil {
		return 0, err
	}
	if response == nil || response.ToPubKey != target || response.TargetRttNs < 0 || response.TargetRttNs > int64(relayProbeTimeout) {
		return 0, errors.New("中继返回了无效的目标 RTT")
	}
	return localRTT + time.Duration(response.TargetRttNs), nil
}

// AutoRelayConnect RPC 只探测目标，不发现新节点，也不创建转发。
func (j *jettyControlServer) AutoRelayConnect(ctx context.Context, request *jetty_grpc.AutoRelayConnectRequest) (*jetty_grpc.AutoRelayConnectRespown, error) {
	if request == nil || request.ToPubKey == "" || !directOnlinePeer(j.info) {
		return nil, errors.New("自动中继：请求必须来自在线直连节点")
	}
	m := GetManager()
	if m == nil {
		return nil, errors.New("自动中继：管理器未初始化")
	}
	target, ok := m.GetInfoByPubKey(request.ToPubKey)
	if !ok || !directOnlinePeer(target) || target == j.info {
		return nil, errors.New("自动中继：未直连在线目标")
	}
	rtt, err := target.MeasureLatency(ctx, relayProbeTimeout)
	if err != nil {
		return nil, err
	}
	return &jetty_grpc.AutoRelayConnectRespown{ToPubKey: request.ToPubKey, TargetRttNs: int64(rtt)}, nil
}

func (m *NatInfoManager) connectAutoRelay(ctx context.Context, target string, relay *Info) error {
	if !directOnlinePeer(relay) {
		return errors.New("中继已离线或不再是直连")
	}
	forward := &Forward{Name: "relay-" + target, Info: ForwardInfo{
		LAddr: "127.0.0.1:" + m.Config.Common.ListenPort, RAddr: "127.0.0.1:0", Proto: "udp",
	}}
	uid, err := relay.startForward(ctx, forward)
	if err != nil {
		return err
	}
	response, err := relay.grpcClient.ToRelayRequest(ctx, &jetty_grpc.RelayRequest{
		ForwardId: uid, ToPubKey: target, FromPubKey: m.Config.Key.PublicKey, RequireDirect: true,
	})
	if err == nil && (response == nil || !response.Success) {
		err = errors.New("中继未确认连接")
	}
	if err != nil {
		relay.stopRemoteForward(uid)
		return err
	}
	// 对端注册成功和本机注册成功可能存在很短的时间差。
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if connected, ok := m.GetInfoByPubKey(target); ok && connected != nil && connected.GetStatus() == "Online" {
			connected.SetRelay(true)
			return nil
		}
		select {
		case <-ctx.Done():
			relay.stopRemoteForward(uid)
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// 只在拨号和注册期间绑定请求取消，成功的连接保持节点自身的生命周期。
func (m *NatInfoManager) connectRelayIncoming(ctx context.Context, addr net.Addr) (*Info, error) {
	conn, err := m.QUICTransport.Dial(ctx, addr, m.Config.TlsConfig, m.Config.QuicConfig)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.CloseWithError(0, "relay connection canceled") })
	defer stop()
	info, err := m.Register(conn, 1, nil)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		_ = info.Close()
		return nil, err
	}
	return info, nil
}

func (info *Info) stopRemoteForward(id string) {
	if f, ok := info.GetForwardByID(id); ok {
		f.Stop()
	}
	_ = info.requestStopForward(id)
	info.removeForwardByID(id)
}

func (info *Info) requestStopForward(id string) error {
	if info.grpcClient == nil {
		return errors.New("节点控制连接未初始化")
	}
	ctx, cancel := context.WithTimeout(context.Background(), relayProbeTimeout)
	defer cancel()
	r, err := info.grpcClient.StopForward(ctx, &jetty_grpc.ForwardRespown{ForwardId: []byte(id)})
	if err != nil {
		return err
	}
	if r == nil || !r.Success {
		return errors.New("对端未确认停止转发")
	}
	return nil
}

func (j *jettyControlServer) StopForward(_ context.Context, request *jetty_grpc.ForwardRespown) (*jetty_grpc.BaseRespown, error) {
	if j.info == nil || request == nil || len(request.ForwardId) == 0 {
		return nil, errors.New("无效的转发取消请求")
	}
	j.info.forwardSetupMu.Lock()
	defer j.info.forwardSetupMu.Unlock()
	now := time.Now()
	for id, until := range j.info.stoppedForwards {
		if !now.Before(until) {
			delete(j.info.stoppedForwards, id)
		}
	}
	if j.info.stoppedForwards == nil {
		j.info.stoppedForwards = make(map[string]time.Time)
	}
	// 短暂保留取消标记，拒绝在 StopForward 之后才到达的创建请求。
	if len(j.info.stoppedForwards) >= 4096 {
		var oldest string
		var expiry time.Time
		for id, until := range j.info.stoppedForwards {
			if expiry.IsZero() || until.Before(expiry) {
				oldest, expiry = id, until
			}
		}
		delete(j.info.stoppedForwards, oldest)
	}
	j.info.stoppedForwards[string(request.ForwardId)] = now.Add(time.Minute)
	if f, ok := j.info.GetForwardByID(string(request.ForwardId)); ok {
		f.Stop()
	}
	return &jetty_grpc.BaseRespown{Success: true}, nil
}
