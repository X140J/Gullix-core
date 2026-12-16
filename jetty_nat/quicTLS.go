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
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"math/big"
	"time"

	"github.com/quic-go/quic-go"
)

func GenTLSConfig() (*tls.Config, error) {
	// 原实现忽略了这两个错误：一旦生成失败会拿到 nil 证书，
	// QUIC 握手会以难以定位的方式失败，这里改为显式返回错误。
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, fmt.Errorf("生成 QUIC 私钥失败: %w", err)
	}

	tmpl := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		DNSNames:              []string{"p2p"},
		NotBefore:             time.Now().Add(-1 * time.Minute),
		NotAfter:              time.Now().Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}

	certDER, err := x509.CreateCertificate(
		rand.Reader, &tmpl, &tmpl, &key.PublicKey, key,
	)
	if err != nil {
		return nil, fmt.Errorf("生成 QUIC 证书失败: %w", err)
	}

	return &tls.Config{
		Certificates: []tls.Certificate{
			{
				Certificate: [][]byte{certDER},
				PrivateKey:  key,
			},
		},
		NextProtos: []string{"p2p"},
		// 说明：P2P 场景下证书是每次运行临时生成的，无法预置信任链，
		// 因此这里跳过 TLS 校验，身份认证依赖上层的 Ed25519 挑战-应答与白名单。
		// 若开启白名单模式，请务必保证 WhiteListMode=true，否则任何节点都能接入。
		InsecureSkipVerify: true,
		MinVersion:         tls.VersionTLS12,
	}, nil
}

func GetQUICConfig() *quic.Config {

	cfg := &quic.Config{
		KeepAlivePeriod:                2 * time.Second,
		MaxIdleTimeout:                 20 * time.Second,
		InitialStreamReceiveWindow:     512 * 1024,
		MaxStreamReceiveWindow:         2 * 1024 * 1024,
		InitialConnectionReceiveWindow: 20 * 1024 * 1024,
		MaxConnectionReceiveWindow:     100 * 1024 * 1024,
		EnableDatagrams:                true,
		// 原来是 100000：单个连接即可要求对端为 10 万条流分配状态，
		// 属于明确的放大式 DoS 面，这里收敛到业务实际需要的量级。
		MaxIncomingStreams:    4096,
		MaxIncomingUniStreams: -1,
	}

	return cfg
}
