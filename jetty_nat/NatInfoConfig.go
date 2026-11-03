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
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"core/logger"

	"github.com/quic-go/quic-go"
)

func (m *NatInfoManager) init() error {
	m.Ctx, m.Cancel = context.WithCancel(context.Background())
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
		return errors.New("用户名称为空！")
	}

	UDPAddr, err := net.ResolveUDPAddr("udp", "0.0.0.0:"+listenPort)
	if err != nil {
		return err
	}
	pc, err := m.GetUDPConn(UDPAddr)
	if err != nil {
		return err
	}

	monitorConn := &TrafficMonitorConn{PacketConn: pc}
	transport := &quic.Transport{
		Conn: monitorConn,
	}

	m.QUICTransport = transport
	listener, err := transport.Listen(cfg.TlsConfig, cfg.QuicConfig)
	if err != nil {
		return err
	}
	go HandleQuicListener(m.Ctx, listener)

	if cfg.Forward.On {
		forwardDir := filepath.Dir(cfg.Forward.ForwardPath)
		if err := os.MkdirAll(forwardDir, 0755); err != nil {
			logger.Sugar.Error("创建转发规则目录失败:", err)
			return err
		}

		data, err := os.ReadFile(cfg.Forward.ForwardPath)
		if err == nil && len(data) > 0 {
			var savedForwards map[string]*ForwardServer

			if err := json.Unmarshal(data, &savedForwards); err != nil {
				logger.Sugar.Errorf("解析本地转发规则(JSON)失败: %v", err)
			} else {
				validCount := 0

				m.mu.Lock()
				if m.ForwardServer == nil {
					m.ForwardServer = make(map[string]*ForwardServer)
				}

				for name, f := range savedForwards {
					// 仅做最基础的合法性校验 (在内存中纳秒级完成)
					_, _, splitErr := net.SplitHostPort(f.LAddr)
					if splitErr != nil {
						logger.Sugar.Warnf("跳过损坏的规则 [%s]: %v", name, splitErr)
						continue
					}
					m.ForwardServer[name] = f
					validCount++
				}
				m.mu.Unlock()

				logger.Sugar.Infof("核心启动: 恢复了 %d 条转发规则", validCount)
			}
		}
	}

	// 速度监控协程 (保持不变)
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-m.Ctx.Done():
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

	if cfg.Lighthouse.AutoConnect {
		go func() {
			var wg sync.WaitGroup
			ipaddr := cfg.Lighthouse.Addr
			logger.Sugar.Infof("开始自动连接服务:%s", ipaddr)
			addr, err := net.ResolveUDPAddr("udp", ipaddr)
			if err != nil {
				logger.Sugar.Warnf("解析udp addr失败:%s，跳过自动连接", err)
				return
			}

			err = m.DirectConnect(addr)
			if err != nil {
				logger.Sugar.Warnf("自动连接服务失败:%s", err)
				return
			}
			keys := LoadAutoConnKeys(autoConnPath)
			for n := range keys {
				k := keys[n]

				wg.Go(func() {
					err := m.ToPubKeyConnect(k)
					if err != nil {
						logger.Sugar.Warnf("自动公钥连接 %s 失败: %s", k, err)
					}
				})

			}
			wg.Wait()
			logger.Sugar.Infof("已完成自动连接")
		}()
	}

	return nil
}

// GetUDPConn 开启一个UDPConn
func (m *NatInfoManager) GetUDPConn(addr *net.UDPAddr) (*net.UDPConn, error) {
	pc, err := net.ListenUDP("udp", addr)
	if err != nil {
		return nil, err
	}
	go func() {
		select {
		case <-m.Ctx.Done():
			pc.Close()
		}
	}()
	return pc, nil
}

// FlushConfig 刷新内存中的config
func (m *NatInfoManager) FlushConfig() error {
	appCfg, err := LoadOrCreateConfig(ConfigPath)
	if err != nil {
		logger.Sugar.Error("加载/创建配置文件失败:", err)
		return err
	}
	m.mu.Lock()
	m.Config = appCfg
	m.mu.Unlock()

	ConfigReLoadCh.Publish(appCfg)
	return nil
}

func (m *NatInfoManager) GetConfig() *AppConfig {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.Config
}
