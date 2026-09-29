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
	"crypto/tls"
	"os"
	"path/filepath"
	"sync"

	"core/core_grpc"
	"core/logger"

	"github.com/quic-go/quic-go"
	"gopkg.in/ini.v1"
)

const CONFIG_PATH = "./config/core.ini"

// AppConfig 对应整个 ini 文件
type AppConfig struct {
	Key        KeyConfig         `ini:"KeyConfig"`
	Common     CommonConfig      `ini:"CommonConfig"`
	Lighthouse LighthouseConfig  `ini:"LighthouseConfig"`
	Forward    ForwardConfig     `ini:"ForwardConfig"`
	Tun        TunConfig         `ini:"TunConfig"`
	FirstTime  bool              `ini:"FirstTime"`
	Whitelist  map[string]string `ini:"-"`
	TlsConfig  *tls.Config       `ini:"-"`
	QuicConfig *quic.Config      `ini:"-"`
	mu         sync.RWMutex      `ini:"-"`
}

type KeyConfig struct {
	PublicKey  string `ini:"PublicKey"`
	PrivateKey string `ini:"PrivateKey"`
	PassKey    string `ini:"PassKey"`
}

type TunConfig struct {
	On          bool   `ini:"On"`
	AutoForward bool   `ini:"AutoForward"`
	IPPool      string `ini:"IPPool"`
	Gateway     string `ini:"Gateway"`
	CopyNetWork bool   `ini:"CopyNetWork"`
}

type ThemeConfig struct {
	Name   string `ini:"name"`
	IsDark bool   `ini:"IsDark"`
}

type LighthouseConfig struct {
	AutoConnect bool   `ini:"AutoConnect"`
	Addr        string `ini:"Addr"`
}

type CommonConfig struct {
	DaemonAddr    string `ini:"DaemonAddr"`
	CoreGRPCAddr  string `ini:"CoreGRPCAddr"`
	ListenPort    string `ini:"listenPort"`
	Name          string `ini:"name"`
	WhiteListMode bool   `ini:"WhiteListMode"`
}

type ForwardConfig struct {
	On          bool   `ini:"On"`
	ForwardPath string `ini:"ForwardPath"`
}

// LoadOrCreateConfig 尝试加载 ini 文件；如果不存在，则创建并写入默认值
func LoadOrCreateConfig(filePath string) (*AppConfig, error) {
	defaultConfig := &AppConfig{
		Common: CommonConfig{
			DaemonAddr:   "127.0.0.1:6700",
			CoreGRPCAddr: "127.0.0.1:9000",
			ListenPort:   "5502", // 默认端口
			Name:         "null", // 默认名称
		},
		Lighthouse: LighthouseConfig{
			AutoConnect: true,
			Addr:        "scpu.top:5504",
		},
		Forward: ForwardConfig{
			On:          false,
			ForwardPath: "./config/forward",
		},
		Tun: TunConfig{
			On:          false,
			AutoForward: false,
			IPPool:      "192.168.90.0/24",
			Gateway:     "192.168.90.1",
		},
		FirstTime: true,
		// 必须显式初始化：否则下面把 [whitelist] 条目写进 nil map 会直接 panic
		Whitelist: make(map[string]string),
	}

	Dir := filepath.Dir(filePath)
	if err := os.MkdirAll(Dir, 0755); err != nil {
		logger.Sugar.Info("[ERROR] [LOG] create log directory failed:", err)
		return nil, err
	}

	if _, err := os.Stat(filePath); os.IsNotExist(err) {
		logger.Sugar.Infof("配置文件 %s 不存在，正在创建默认配置...", filePath)
		cfg := ini.Empty()
		err := ini.ReflectFrom(cfg, defaultConfig)
		if err != nil {
			return nil, err
		}
		err = cfg.SaveTo(filePath)
		if err != nil {
			return nil, err
		}
		return defaultConfig, nil
	}

	// 3. 如果文件存在，直接读取并映射到结构体
	cfg, err := ini.Load(filePath)
	if err != nil {
		return nil, err
	}

	err = cfg.MapTo(defaultConfig)
	if err != nil {
		return nil, err
	}

	// 防御性保证：Whitelist 必须可写，否则下面的赋值会 panic
	if defaultConfig.Whitelist == nil {
		defaultConfig.Whitelist = make(map[string]string)
	}

	sec := cfg.Section("whitelist")
	if sec != nil {
		// 遍历该节区下的所有 Key，塞入我们的内存 map
		for _, key := range sec.Keys() {
			defaultConfig.Whitelist[key.Name()] = key.Value()
		}
	}

	return defaultConfig, nil
}

// SaveConfig 将当前内存中的配置结构体重新写回 ini 文件
func (a *AppConfig) SaveConfig(filePath string) error {
	cfg := ini.Empty()

	// 1. 自动反射写入结构体 (此时 Whitelist 因为有 ini:"-" 会被忽略)
	err := ini.ReflectFrom(cfg, a)
	if err != nil {
		return err
	}

	sec, err := cfg.NewSection("whitelist")
	if err != nil {
		return err
	}

	for pubKey, noteName := range a.Whitelist {
		_, err := sec.NewKey(pubKey, noteName)
		if err != nil {
			logger.Sugar.Errorf("写入白名单失败: %v", err)
		}
	}

	// 2. 保存到指定路径
	return cfg.SaveTo(filePath)
}

type AppConfigDTO struct {
	PublicKey     string            `json:"public_key"`
	PassKey       string            `json:"pass_key"`
	DaemonAddr    string            `json:"daemon_addr"`
	ListenPort    string            `json:"listen_port"`
	Name          string            `json:"my_name"`
	ForwardOn     bool              `json:"forward_on"`
	ForwardPath   string            `json:"forward_path"`
	TunOn         bool              `json:"tun_on"`
	AutoForward   bool              `json:"auto_forward"`
	IPPool        string            `json:"ip_pool"`
	Gateway       string            `json:"gateway"`
	CopyNetWork   bool              `json:"copy_net_work"`
	FirstTime     bool              `json:"first_time"`
	WhiteListMode bool              `json:"white_list_mode"`
	Whitelist     map[string]string `json:"whitelist"`
}

func (m *NatInfoManager) UpdateConfig(currentDTO AppConfigDTO) error {
	cfg := m.Config

	cfg.mu.Lock()
	// 同步 Common 部分 (注意 DTO 与 Config 的字段映射关系)
	cfg.Common.Name = currentDTO.Name
	cfg.Common.ListenPort = currentDTO.ListenPort
	cfg.Common.WhiteListMode = currentDTO.WhiteListMode

	// 同步 Key 部分
	cfg.Key.PassKey = currentDTO.PassKey

	// 同步 Forward 部分
	cfg.Forward.On = currentDTO.ForwardOn
	cfg.Forward.ForwardPath = currentDTO.ForwardPath

	// 同步 Tun 部分
	cfg.Tun.On = currentDTO.TunOn
	cfg.Tun.AutoForward = currentDTO.AutoForward
	cfg.Tun.IPPool = currentDTO.IPPool
	cfg.Tun.Gateway = currentDTO.Gateway
	cfg.Tun.CopyNetWork = currentDTO.CopyNetWork

	// 同步白名单 (DTO 内部已处理深拷贝)
	cfg.Whitelist = currentDTO.Whitelist
	cfg.mu.Unlock()

	return cfg.SaveConfig(CONFIG_PATH)
}

func (a *AppConfig) DTO() *core_grpc.AppConfigDTO {
	a.mu.RLock()
	defer a.mu.RUnlock()

	var whitelistCopy map[string]string
	if a.Whitelist != nil {
		whitelistCopy = make(map[string]string, len(a.Whitelist))
		for k, v := range a.Whitelist {
			whitelistCopy[k] = v
		}
	}

	return &core_grpc.AppConfigDTO{
		// KeyConfig
		PublicKey: a.Key.PublicKey,
		PassKey:   a.Key.PassKey,

		// CommonConfig
		DaemonAddr:    a.Common.DaemonAddr,
		ListenPort:    a.Common.ListenPort,
		Name:          a.Common.Name,
		WhiteListMode: a.Common.WhiteListMode,

		// ForwardConfig
		ForwardOn:   a.Forward.On,
		ForwardPath: a.Forward.ForwardPath,

		// TunConfig
		TunOn:       a.Tun.On,
		AutoForward: a.Tun.AutoForward,
		IPPool:      a.Tun.IPPool,
		Gateway:     a.Tun.Gateway,
		CopyNetWork: a.Tun.CopyNetWork,

		FirstTime: a.FirstTime,
		Whitelist: whitelistCopy,
	}
}
