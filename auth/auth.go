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

package auth

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"errors"
)

// GenerateKeyPair 生成公钥和私钥对 (软件第一次启动时调用，并保存在 config.ini 里)
func GenerateKeyPair() (publicKeyHex string, privateKeyHex string, err error) {
	// 生成 Ed25519 密钥对
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return "", "", err
	}

	// 转换为 Hex 字符串，方便存入配置文件或当做代号发给别人
	return hex.EncodeToString(pub), hex.EncodeToString(priv), nil
}

// SignChallenge 客机操作：使用自己的私钥，对主机发来的随机挑战码进行“签名”
func SignChallenge(privateKeyHex string, challenge []byte) (string, error) {
	privBytes, err := hex.DecodeString(privateKeyHex)
	if err != nil || len(privBytes) != ed25519.PrivateKeySize {
		return "", errors.New("无效的私钥")
	}

	privateKey := ed25519.PrivateKey(privBytes)

	// 进行数字签名
	signature := ed25519.Sign(privateKey, challenge)
	return hex.EncodeToString(signature), nil
}

// VerifySignature 主机操作：使用客机的公钥，验证这个签名到底是不是他签的
func VerifySignature(publicKeyHex string, challenge []byte, signatureHex string) bool {
	pubBytes, err := hex.DecodeString(publicKeyHex)
	if err != nil || len(pubBytes) != ed25519.PublicKeySize {
		return false
	}

	sigBytes, err := hex.DecodeString(signatureHex)
	if err != nil || len(sigBytes) != ed25519.SignatureSize {
		return false
	}

	publicKey := ed25519.PublicKey(pubBytes)

	// 底层的数学定律会核对公钥、原始挑战码和签名是否完美匹配
	return ed25519.Verify(publicKey, challenge, sigBytes)
}

// GeneratePassKey 生成本地 IPC 通信密钥，用于 HTTPS 与 gRPC 接口鉴权。
// 密钥不能为空：空密钥会让所有本机进程都能调用核心接口。
func GeneratePassKey() (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}
