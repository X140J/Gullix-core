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
	"fmt"
	"net"
	"time"

	"core/logger"

	"github.com/quic-go/quic-go"
)

func (m *NatInfoManager) init() error {
	m.ctx, m.cancel = context.WithCancel(context.Background())
	tlsConf, err := GenTLSConfig()
	if err != nil {
		return err
	}
	m.Config.TlsConfig = tlsConf
	m.Config.QuicConfig = GetQUICConfig()
	cfg := m.GetConfig()
	listenPort := cfg.Common.ListenPort

	name := cfg.Common.Name
	if name == "null" || name == "" {
		return errors.New("节点名称为空：请在 config/core.ini 的 [Common] 中配置 Name（且不能为字面量 null）")
	}

	UDPAddr, err := net.ResolveUDPAddr("udp", "0.0.0.0:"+listenPort)
	if err != nil {
		return err
	}
	pc, err := getUDPConn(UDPAddr, m.ctx)
	if err != nil {
		return err
	}

	monitorConn := &TrafficMonitorConn{PacketConn: pc}
	transport := &quic.Transport{
		Conn: monitorConn,
	}

	m.quicTransport = transport
	listener, err := transport.Listen(cfg.TlsConfig, cfg.QuicConfig)
	if err != nil {
		return err
	}
	go HandleQuicListener(m.ctx, listener)

	if cfg.Forward.On {
		rules, err := loadForwardRules(cfg.Forward.ForwardPath)
		if err != nil {
			return err
		}
		m.mu.Lock()
		m.forwardServer = rules
		m.mu.Unlock()
		logger.Sugar.Infof("核心启动: 恢复了 %d 条转发规则", len(rules))
	}

	// 速度监控协程 (保持不变)
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-m.ctx.Done():
				m.CloseAllForwards()
				m.CloseAllConnection()
				return
			case <-ticker.C:
				rx, tx := monitorConn.GetAndReset()
				m.CurrentSpeed.CurrentRxSpeed = rx
				m.CurrentSpeed.CurrentTxSpeed = tx
				CurrentSpeedCh.Publish(m.CurrentSpeed)
			}
		}
	}()

	m.startNetworkDiagnostics(cfg.Network)
	if cfg.Lighthouse.AutoConnect {
		go func() {
			targets := append([]string{cfg.Lighthouse.Addr}, LoadAutoConnKeys(autoConnPath)...)
			autoConnectTargets(m.ctx, targets, m.DirectConnect, m.ToPubKeyConnect)
		}()
	}

	return nil
}

func (m *NatInfoManager) AutoConnectTargets() {
	autoConnectTargets(m.ctx, LoadAutoConnKeys(autoConnPath), m.DirectConnect, m.ToPubKeyConnect)
}

// getUDPConn 开启一个UDPConn
func getUDPConn(addr *net.UDPAddr, Ctx context.Context) (*net.UDPConn, error) {
	pc, err := net.ListenUDP("udp", addr)
	if err != nil {
		return nil, err
	}
	go func() {
		select {
		case <-Ctx.Done():
			pc.Close()
		}
	}()
	return pc, nil
}

func (m *NatInfoManager) GetConfig() *AppConfig {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.Config
}

func (m *NatInfoManager) AddWhitelistPubKey(pubkey, node string) error {
	m.mu.Lock()
	whitelistCopy := m.Config.Whitelist
	m.mu.Unlock()

	if whitelistCopy == nil {
		return fmt.Errorf("白名单未初始化")
	}
	whitelistCopy[pubkey] = node

	return SaveWhitelist(WhiteListPath, whitelistCopy)
}
