package JettyNat

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"sync/atomic"
	"time"
)

const (
	peerPermissionsPath    = "./config/peer-permissions.json"
	maxPeerListeners       = 32
	maxPeerRelayListeners  = 8
	maxRemoteListeners     = 200
	relayActivationTimeout = 15 * time.Second
)

var remoteListenerCount atomic.Int32

type peerPermission struct {
	TunJoin       bool                    `json:"tun_join"`
	ForwardListen []forwardPermissionRule `json:"forward_listen"`
	ForwardDial   []forwardPermissionRule `json:"forward_dial"`
}

type forwardPermissionRule struct {
	Network   string `json:"network"`
	Protocol  string `json:"protocol"`
	PortStart uint16 `json:"port_start"`
	PortEnd   uint16 `json:"port_end"`
}

func loadPeerPermissions(path string) (map[string]peerPermission, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var permissions map[string]peerPermission
	if err := json.Unmarshal(data, &permissions); err != nil {
		return nil, err
	}
	if permissions == nil {
		return nil, errors.New("对端权限必须为 JSON 对象")
	}
	for key, permission := range permissions {
		decoded, err := hex.DecodeString(key)
		if err != nil || len(decoded) != authPublicKeySize || hex.EncodeToString(decoded) != key {
			return nil, errors.New("对端权限包含无效设备公钥")
		}
		for _, rules := range [][]forwardPermissionRule{permission.ForwardListen, permission.ForwardDial} {
			for i, rule := range rules {
				prefix, err := netip.ParsePrefix(rule.Network)
				if err != nil {
					addr, err := netip.ParseAddr(rule.Network)
					if err != nil || addr.Zone() != "" {
						return nil, errors.New("转发权限需要有效的数字 IP 地址或 CIDR")
					}
					prefix = netip.PrefixFrom(addr, addr.BitLen())
				}
				if prefix.Addr().Is4In6() || rule.PortStart == 0 || rule.PortEnd < rule.PortStart ||
					rule.Protocol != "tcp" && rule.Protocol != "udp" && rule.Protocol != "any" {
					return nil, errors.New("转发权限的协议或端口范围无效")
				}
				rules[i].Network = prefix.Masked().String()
			}
		}
	}
	return permissions, nil
}

func (cfg *AppConfig) allowsTunJoin(key string) bool {
	cfg.mu.RLock()
	defer cfg.mu.RUnlock()
	_, trusted := cfg.Whitelist[key]
	return trusted && cfg.Tun.On && cfg.peerPermissions[key].TunJoin
}

func (cfg *AppConfig) allowsForward(key, endpoint, protocol string, listen bool) bool {
	addr, err := netip.ParseAddrPort(endpoint)
	if err != nil || addr.Port() == 0 || addr.Addr().Zone() != "" || addr.Addr().Is4In6() ||
		(!listen && addr.Addr().IsUnspecified()) || (protocol != "tcp" && protocol != "udp") {
		return false
	}
	cfg.mu.RLock()
	defer cfg.mu.RUnlock()
	if _, trusted := cfg.Whitelist[key]; !trusted || !cfg.Forward.On {
		return false
	}
	permission := cfg.peerPermissions[key]
	rules := permission.ForwardDial
	if listen {
		rules = permission.ForwardListen
	}
	for _, rule := range rules {
		prefix, err := netip.ParsePrefix(rule.Network)
		if err == nil && prefix.Contains(addr.Addr()) && (rule.Protocol == "any" || rule.Protocol == protocol) &&
			addr.Port() >= rule.PortStart && addr.Port() <= rule.PortEnd {
			return true
		}
	}
	return false
}

func (f ForwardInfo) relayRequest() bool {
	return f.Proto == "udp" && f.RAddr == "127.0.0.1:0" && relayLoopback(f.LAddr)
}

func relayLoopback(endpoint string) bool {
	addr, err := netip.ParseAddrPort(endpoint)
	return err == nil && addr.Addr() == netip.AddrFrom4([4]byte{127, 0, 0, 1}) && addr.Port() != 0
}

func (f *Forward) claimRelay() bool {
	return f.Master && f.relay && f.context().Err() == nil && f.relayClaimed.CompareAndSwap(false, true)
}

func (info *Info) checkForwardDial(f *Forward) error {
	if !info.peerAuthorized() || f.Master {
		return errors.New("仅允许已准入的对端使用已建立的目标侧转发")
	}
	if f.relay && f.Info.Proto == "udp" && relayLoopback(f.Info.LAddr) {
		return nil
	}
	m := GetManager()
	if m == nil || m.Config == nil || !m.Config.allowsForward(info.GetPubKey(), f.Info.LAddr, f.Info.Proto, false) {
		return fmt.Errorf("对端未获准拨号至 %s/%s", f.Info.LAddr, f.Info.Proto)
	}
	return nil
}
