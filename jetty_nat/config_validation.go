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
	"bytes"
	"crypto/ed25519"
	"encoding/hex"
	"fmt"
	"net"
	"strconv"
	"strings"
)

// ConfigError 可由启动器按 Code/Path/Field 分类；不包含配置原始值。
type ConfigError struct {
	Code    string
	Path    string
	Field   string
	Message string
	Cause   error
}

func (e *ConfigError) Error() string {
	location := e.Path
	if e.Field != "" {
		location += " [" + e.Field + "]"
	}
	return fmt.Sprintf("%s %s: %s", e.Code, location, e.Message)
}

func (e *ConfigError) Unwrap() error { return e.Cause }

func invalidConfig(field, message string) error {
	return &ConfigError{Code: "CONFIG_INVALID", Field: field, Message: message}
}

// Validate 在任何监听、密钥生成、配置写回之前执行。
func (a *AppConfig) Validate() error {
	if a == nil {
		return invalidConfig("", "配置为空")
	}
	name := strings.TrimSpace(a.Common.Name)
	if name == "" || name == "null" || name != a.Common.Name || strings.ContainsAny(name, "|\r\n\x00") {
		return invalidConfig("CommonConfig.name", "节点名称不能为空、null、带首尾空白或协议分隔符")
	}
	port, err := strconv.ParseUint(a.Common.ListenPort, 10, 16)
	if err != nil || port == 0 {
		return invalidConfig("CommonConfig.listenPort", "端口必须是 1 到 65535 的数字")
	}
	for _, endpoint := range []struct{ field, addr string }{
		{"CommonConfig.CoreGRPCAddr", a.Common.CoreGRPCAddr},
	} {
		host, port, err := net.SplitHostPort(endpoint.addr)
		ip := net.ParseIP(host)
		if err != nil || (host != "localhost" && (ip == nil || !ip.IsLoopback())) {
			return invalidConfig(endpoint.field, "本地控制接口必须使用回环地址和有效端口")
		}
		p, err := strconv.ParseUint(port, 10, 16)
		if err != nil || p == 0 {
			return invalidConfig(endpoint.field, "本地控制接口端口必须是 1 到 65535 的数字")
		}
	}
	pub, err := hex.DecodeString(a.Key.PublicKey)
	if err != nil || len(pub) != ed25519.PublicKeySize {
		return invalidConfig("KeyConfig.PublicKey", "需要有效的 Ed25519 十六进制公钥，请先初始化或恢复身份")
	}
	priv, err := hex.DecodeString(a.Key.PrivateKey)
	if err != nil || len(priv) != ed25519.PrivateKeySize {
		return invalidConfig("KeyConfig.PrivateKey", "需要有效的 Ed25519 十六进制私钥，请先初始化或恢复身份")
	}
	derived := ed25519.NewKeyFromSeed(priv[:ed25519.SeedSize])
	if !bytes.Equal(priv, derived) || !bytes.Equal(pub, derived[ed25519.SeedSize:]) {
		return invalidConfig("KeyConfig.PrivateKey", "公私钥不匹配或私钥损坏；不会自动替换节点身份")
	}
	if strings.TrimSpace(a.Key.PassKey) == "" || strings.TrimSpace(a.Key.PassKey) != a.Key.PassKey {
		return invalidConfig("KeyConfig.PassKey", "本地通信密钥不能为空或带首尾空白，请先初始化")
	}
	if a.Lighthouse.AutoConnect && a.Lighthouse.Addr != "" {
		if err := validateAutoConnAddr(a.Lighthouse.Addr); err != nil {
			return invalidConfig("LighthouseConfig.Addr", "自动连接地址格式无效")
		}
	}
	if a.Forward.On && strings.TrimSpace(a.Forward.ForwardPath) == "" {
		return invalidConfig("ForwardConfig.ForwardPath", "开启转发时必须指定规则文件")
	}
	if a.Tun.On {
		ip, subnet, err := net.ParseCIDR(a.Tun.IPPool)
		gateway := net.ParseIP(a.Tun.Gateway)
		if err != nil || ip.To4() == nil {
			return invalidConfig("TunConfig.IPPool", "需要有效的 IPv4 CIDR 地址池")
		}
		if gateway == nil || gateway.To4() == nil || !subnet.Contains(gateway) {
			return invalidConfig("TunConfig.Gateway", "网关必须在 IPv4 地址池内")
		}
	}
	if a.Common.AuthApproveTimeout < 0 {
		return invalidConfig("CommonConfig.AuthApproveTimeout", "授权超时不能为负数（秒）；0 表示使用默认值")
	}
	return nil
}
