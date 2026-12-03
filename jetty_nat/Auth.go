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
	"encoding/hex"
	"fmt"
)

// verifyRemoteIdentity 执行挑战-应答逻辑与白名单/外部授权校验。
// 签名校验永远执行：外部授权只放行"白名单"这道门，绝不绕过身份核验。
func (info *Info) verifyRemoteIdentity() error {

	challenge := make([]byte, 32)
	_, err := rand.Read(challenge)
	if err != nil {
		return fmt.Errorf("生成挑战码失败: %v", err)
	}

	authReq, err := info.grpcClient.AuthChallenge(context.Background(), &jetty_grpc.AuthChallengeRequest{
		Code: hex.EncodeToString(challenge),
	})
	if err != nil {
		return fmt.Errorf("身份验证请求失败 (远端=%s): %v", info.GetName(), err)
	}

	remoteSig := authReq.RemoteSig

	info.mu.Lock()
	remotePubKey := info.PublicKey
	remoteAddr := ""
	if info.Addr != nil {
		remoteAddr = info.Addr.String()
	}
	info.mu.Unlock()

	// 1) 签名核验：证明对方确实持有该公钥，必须始终通过。
	if !auth.VerifySignature(remotePubKey, challenge, remoteSig) {
		return fmt.Errorf("签名核对失败：无法验证公钥 %s 对挑战码的签名（疑似身份伪造，远端=%s）", remotePubKey, remoteAddr)
	}

	// 2) 白名单门：未开启白名单或已授权，直接放行。
	cfg := NatInfoMgr.GetConfig()
	if !cfg.Common.WhiteListMode || cfg.IsKeyAllowed(remotePubKey) {
		return nil
	}

	// 3) 未授权：挂起等待外部快速授权。
	return info.requestExternalApproval(remotePubKey, remoteAddr)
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
