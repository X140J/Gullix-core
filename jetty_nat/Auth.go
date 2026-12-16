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
	"core/auth"
	"core/jetty_grpc"
	"core/logger"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	authChallengeSize = 32
	authExporterSize  = 32
	authPublicKeySize = 32
	authPayloadSize   = authChallengeSize + authExporterSize + authPublicKeySize
)

func (info *Info) authExporter() ([]byte, error) {
	if info == nil || info.quic.Conn == nil {
		return nil, errors.New("QUIC 连接不可用")
	}
	connectionState := info.quic.Conn.ConnectionState()
	exporter, err := connectionState.TLS.ExportKeyingMaterial("gullix-auth-v1", nil, authExporterSize)
	if err != nil {
		return nil, fmt.Errorf("导出身份验证密钥失败: %w", err)
	}
	return exporter, nil
}

func authChallengePayload(challenge, exporter []byte, initiatorKey string) ([]byte, error) {
	if len(challenge) != authChallengeSize || len(exporter) != authExporterSize {
		return nil, errors.New("身份验证挑战长度无效")
	}
	initiatorPubKey, err := hex.DecodeString(initiatorKey)
	if err != nil || len(initiatorPubKey) != authPublicKeySize {
		return nil, errors.New("发起方公钥格式无效")
	}
	payload := make([]byte, 0, authPayloadSize)
	payload = append(payload, challenge...)
	payload = append(payload, exporter...)
	payload = append(payload, initiatorPubKey...)
	return payload, nil
}

func authChallengeDigest(payload []byte, responderKey string) ([]byte, error) {
	if len(payload) != authPayloadSize {
		return nil, errors.New("身份验证挑战长度无效")
	}
	responderPubKey, err := hex.DecodeString(responderKey)
	if err != nil || len(responderPubKey) != authPublicKeySize {
		return nil, errors.New("响应方公钥格式无效")
	}
	h := sha256.New()
	_, _ = h.Write([]byte("gullix-peer-auth-v1\x00"))
	_, _ = h.Write(payload)
	_, _ = h.Write(responderPubKey)
	return h.Sum(nil), nil
}

const peerHandshakeTimeout = 5 * time.Second

// verifyRemoteIdentity checks the signed proof before applying local admission policy.
func (info *Info) verifyRemoteIdentity(cfg *AppConfig) error {
	remoteKey := info.GetPubKey()
	if remoteKey == cfg.Key.PublicKey {
		return errors.New("不能连接自己")
	}
	if err := info.challengePeer(cfg.Key.PublicKey, remoteKey); err != nil {
		return err
	}
	if !cfg.Common.WhiteListMode || cfg.IsKeyAllowed(remoteKey) {
		return nil
	}
	return info.requestExternalApproval(remoteKey, info.Addr.String())
}

func (info *Info) challengePeer(localKey, remoteKey string) error {
	ctx, cancel := context.WithTimeout(info.ctx, peerHandshakeTimeout)
	defer cancel()
	var challenge [authChallengeSize]byte
	if _, err := rand.Read(challenge[:]); err != nil {
		return fmt.Errorf("生成挑战码失败: %w", err)
	}
	exporter, err := info.authExporter()
	if err != nil {
		return err
	}
	payload, err := authChallengePayload(challenge[:], exporter, localKey)
	if err != nil {
		return err
	}
	digest, err := authChallengeDigest(payload, remoteKey)
	if err != nil {
		return err
	}
	proof, err := info.grpcClient.AuthChallenge(ctx, &jetty_grpc.AuthChallengeRequest{Code: hex.EncodeToString(payload)})
	if err != nil {
		return fmt.Errorf("身份验证请求失败: %w", err)
	}
	if !proof.GetSuccess() || !auth.VerifySignature(remoteKey, digest, proof.GetRemoteSig()) {
		return errors.New("会话身份签名核对失败")
	}
	return nil
}

func (info *Info) awaitRemoteApproval(cfg *AppConfig) error {
	ctx, cancel := context.WithTimeout(info.ctx, max(effectiveApproveTimeout(cfg), time.Minute)+10*time.Second)
	defer cancel()
	result, err := info.grpcClient.AwaitPeerApproval(ctx, &jetty_grpc.Null{})
	if status.Code(err) == codes.Unimplemented {
		// Peers still have to validate the session-bound challenge above.
		return nil
	}
	if err != nil {
		return fmt.Errorf("等待对方确认接入失败: %w", err)
	}
	if !result.GetSuccess() {
		return errors.New("对方未批准接入")
	}
	return nil
}

// requestExternalApproval 把未授权节点挂起，推送给订阅者等待裁决。
func (info *Info) requestExternalApproval(pubKey, addr string) error {
	approver := GetConnApprover()
	if approver == nil {
		return fmt.Errorf("拒绝接入：未授权的公钥代号 %s（无在线授权端）", pubKey)
	}

	base := info.ctx
	if base == nil {
		base = context.Background()
	}
	ctx, cancel := context.WithTimeout(base, effectiveApproveTimeout(NatInfoMgr.GetConfig()))
	defer cancel()

	res, err := approver.Approve(ctx, ApproveRequest{
		PubKey: pubKey,
		Name:   info.GetName(),
		Addr:   addr,
	})
	if err != nil {
		return fmt.Errorf("外部授权失败: %v", err)
	}
	if !res.Allow {
		return fmt.Errorf("拒绝接入：外部授权未通过 %s", pubKey)
	}

	if res.Write {
		if err := NatInfoMgr.AddWhitelistPubKey(pubKey, info.GetName()); err != nil {
			// 持久化失败不阻断本次放行，仅记录。
			logger.Sugar.Warnf("持久化白名单失败: %v", err)
		}
	}

	return nil
}

func (a *AppConfig) IsKeyAllowed(key string) bool {
	a.mu.RLock()
	defer a.mu.RUnlock()

	if a.Whitelist == nil {
		return false
	}

	_, ok := a.Whitelist[key]
	return ok
}
