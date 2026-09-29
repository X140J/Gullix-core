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
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"

	"core/auth"
	"core/jetty_grpc"
)

// verifyRemoteIdentity 执行挑战-应答逻辑与白名单校验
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
		return fmt.Errorf("身份验证请求失败: %v", err)
	}

	remoteSig := authReq.RemoteSig

	info.mu.Lock()
	remotePubKey := info.PublicKey
	info.mu.Unlock()

	cfg := NatInfoMgr.GetConfig()
	if cfg.Common.WhiteListMode {
		if !cfg.IsKeyAllowed(remotePubKey) {
			return fmt.Errorf("拒绝接入：未授权的公钥代号 %s", remotePubKey)
		}
	}

	if !auth.VerifySignature(remotePubKey, challenge, remoteSig) {
		return errors.New("签名核对失败！检测到身份伪造")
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

// HandleAuthChallenge 接收主机的挑战码，使用本地私钥签名，并打包成 "公钥|签名" 的格式返回
func HandleAuthChallenge(challengeHex string) Msg {
	challengeBytes, err := hex.DecodeString(challengeHex)
	if err != nil {
		return Msg{Success: false, Message: "非法的挑战码格式"}
	}

	cfg := NatInfoMgr.GetConfig()
	myPrivateKey := cfg.Key.PrivateKey
	myPublicKey := cfg.Key.PublicKey

	signature, err := auth.SignChallenge(myPrivateKey, challengeBytes)
	if err != nil {
		return Msg{Success: false, Message: "内部签名计算失败"}
	}

	replyMessage := fmt.Sprintf("%s|%s", myPublicKey, signature)

	return Msg{
		Success: true,
		Message: replyMessage,
	}
}
