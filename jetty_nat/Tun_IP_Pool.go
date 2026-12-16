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
	"core/tun"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"
)

// IPPool 管理虚拟局域网的 IP 地址分配
type IPPool struct {
	mu sync.Mutex

	subnet     *net.IPNet        // 子网范围，例如 192.168.90.0/24
	gateway    net.IP            // 网关 IP，通常是服务端的 IP (如 192.168.90.1)
	freeIPs    []net.IP          // 当前可用的 IP 队列
	usedIPs    map[string]net.IP // 记录被哪个客户端占用了 [ClientID -> IP]
	ipToClient map[string]string // 反向查找 [IP -> ClientID]
}

// NewIPPool 初始化一个 IP 池
// cidr: "192.168.90.0/24", gateway: "192.168.90.1"
func NewIPPool(cidr string, gatewayStr string) (*IPPool, error) {
	_, ipNet, err := net.ParseCIDR(cidr)
	if err != nil {
		return nil, err
	}
	gateway := net.ParseIP(gatewayStr).To4()
	if gateway == nil {
		return nil, fmt.Errorf("网关地址不是合法的 IPv4")
	}
	if !ipNet.Contains(gateway) {
		return nil, fmt.Errorf("网关 %s 不在子网 %s 内", gatewayStr, cidr)
	}
	if ipNet.IP.To4() == nil {
		return nil, fmt.Errorf("目前只支持 IPv4 子网")
	}
	ones, bits := ipNet.Mask.Size()
	if bits-ones > 20 { // /20 以上就拒绝
		return nil, fmt.Errorf("子网过大（%s），建议使用 /20 以内的子网", cidr)
	}

	pool := &IPPool{
		subnet:     ipNet,
		gateway:    gateway,
		freeIPs:    make([]net.IP, 0),
		usedIPs:    make(map[string]net.IP),
		ipToClient: make(map[string]string),
	}

	networkIP := ipNet.IP.To4()
	broadcast := make(net.IP, len(networkIP))
	copy(broadcast, networkIP)
	for i := range broadcast {
		broadcast[i] |= ^ipNet.Mask[i]
	}

	ip := make(net.IP, len(networkIP))
	copy(ip, networkIP)

	for ; ipNet.Contains(ip); incIP(ip) {
		if !ipNet.Contains(ip) {
			break
		}
		if ip.Equal(networkIP) || ip.Equal(broadcast) || ip.Equal(gateway) {
			continue
		}
		dup := make(net.IP, len(ip))
		copy(dup, ip)
		pool.freeIPs = append(pool.freeIPs, dup)
	}
	return pool, nil
}

// Acquire 为特定的客户端申请一个 IP
func (p *IPPool) Acquire(clientID string) (net.IP, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	// 1. 如果这个客户端已经分配过 IP 了，直接返回原来的（防止重复申请）
	if ip, exists := p.usedIPs[clientID]; exists {
		return ip, nil
	}

	// 2. 检查池子里还有没有剩余 IP
	if len(p.freeIPs) == 0 {
		return nil, fmt.Errorf("IP 池已耗尽，无法分配新地址")
	}

	// 3. 从队列头部拿出一个 IP
	ip := p.freeIPs[0]
	p.freeIPs = p.freeIPs[1:] // 队列切片前进一位

	// 4. 登记造册
	p.usedIPs[clientID] = ip
	p.ipToClient[ip.String()] = clientID

	return ip, nil
}

// Release 回收客户端的 IP
func (p *IPPool) Release(clientID string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if ip, exists := p.usedIPs[clientID]; exists {
		// 从已使用记录中删除
		delete(p.usedIPs, clientID)
		delete(p.ipToClient, ip.String())

		// 把这个 IP 重新放回可用队列的末尾
		p.freeIPs = append(p.freeIPs, ip)
	}
}

// 辅助函数：IP 地址自增 (+1)
func incIP(ip net.IP) {
	for j := len(ip) - 1; j >= 0; j-- {
		ip[j]++
		if ip[j] > 0 {
			break
		}
	}
}

func getOrCreateServerTun(ctx context.Context, gateway, cidr string) (tun.Device, error) {
	serverTun, serverTunErr := tun.OpenTun(
		ctx,
		"jetty-server",
		gateway,
		cidr,
	)
	return serverTun, serverTunErr
}

// FindAvailableIPPool 从 supernetCIDR 中选择一个不冲突的子网，
// 并创建对应的 IPPool。
//
// 例如：
//
//	supernetCIDR = "10.240.0.0/16"
//	poolPrefix   = 24
//
// 可能返回：
//
//	CIDR    = "10.240.3.0/24"
//	Gateway = "10.240.3.1"
//
// occupied 用于传入已经被其他 Overlay 网络占用的网段。
// 例如已有：10.240.1.0/24、10.240.2.0/24。
func FindAvailableIPPool(
	supernetCIDR string,
	poolPrefix int,
	occupied []*net.IPNet,
) (pool *IPPool, cidr string, gateway net.IP, err error) {
	_, supernet, err := net.ParseCIDR(supernetCIDR)
	if err != nil {
		return nil, "", nil, fmt.Errorf("解析超级网段失败: %w", err)
	}

	baseIP := supernet.IP.To4()
	if baseIP == nil {
		return nil, "", nil, fmt.Errorf("只支持 IPv4 网段")
	}

	basePrefix, bits := supernet.Mask.Size()
	if bits != 32 {
		return nil, "", nil, fmt.Errorf("只支持 IPv4 网段")
	}

	if poolPrefix < basePrefix {
		return nil, "", nil, fmt.Errorf(
			"子网前缀 /%d 不能小于超级网段前缀 /%d",
			poolPrefix,
			basePrefix,
		)
	}

	// /30 只能提供两个可用主机地址，实际组网不建议继续缩小。
	if poolPrefix > 30 {
		return nil, "", nil, fmt.Errorf(
			"子网前缀 /%d 太小，建议使用 /30 或更大的地址空间",
			poolPrefix,
		)
	}

	// 防止错误配置导致一次扫描过多候选子网。
	if poolPrefix-basePrefix > 20 {
		return nil, "", nil, fmt.Errorf(
			"候选子网数量过大: /%d -> /%d",
			basePrefix,
			poolPrefix,
		)
	}

	localNetworks, err := getLocalIPv4Networks()
	if err != nil {
		return nil, "", nil, fmt.Errorf("读取本机网卡网段失败: %w", err)
	}

	// 本机网卡网段和调用方传入的已占用网段都需要排除。
	usedNetworks := make([]*net.IPNet, 0, len(localNetworks)+len(occupied))
	usedNetworks = append(usedNetworks, localNetworks...)

	for _, network := range occupied {
		if network == nil {
			continue
		}
		usedNetworks = append(usedNetworks, network)
	}

	networkCount := 1 << uint(poolPrefix-basePrefix)

	// 例如 /24 的步长是 256 个 IPv4 地址。
	addressStep := uint32(1) << uint(32-poolPrefix)
	baseNumber := ipv4ToUint32(baseIP)

	for i := 0; i < networkCount; i++ {
		candidateNumber := baseNumber + uint32(i)*addressStep
		candidateIP := uint32ToIPv4(candidateNumber)

		candidate := &net.IPNet{
			IP:   candidateIP,
			Mask: net.CIDRMask(poolPrefix, 32),
		}

		if overlapsAnyNetwork(candidate, usedNetworks) {
			continue
		}

		// 约定子网第一个可用地址作为虚拟网关。
		// 例如 10.240.3.0/24 -> 10.240.3.1。
		gatewayNumber := candidateNumber + 1
		gateway = uint32ToIPv4(gatewayNumber)

		cidr = candidate.String()

		pool, err = NewIPPool(cidr, gateway.String())
		if err != nil {
			// 当前候选网段不符合 IPPool 约束，继续尝试下一个。
			continue
		}

		return pool, cidr, gateway, nil
	}

	return nil, "", nil, fmt.Errorf(
		"在 %s 中没有找到可用的 /%d 子网",
		supernetCIDR,
		poolPrefix,
	)
}

// getLocalIPv4Networks 获取本机网卡已经使用的 IPv4 网段。
// 注意：它读取的是网卡地址，不是完整的操作系统路由表。
func getLocalIPv4Networks() ([]*net.IPNet, error) {
	interfaces, err := net.Interfaces()
	if err != nil {
		return nil, err
	}

	var networks []*net.IPNet

	for _, iface := range interfaces {
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}

		for _, addr := range addrs {
			switch value := addr.(type) {
			case *net.IPNet:
				ip := value.IP.To4()
				if ip == nil {
					continue
				}

				ones, bits := value.Mask.Size()
				if bits != 32 {
					continue
				}

				networks = append(networks, &net.IPNet{
					IP:   ip.Mask(net.CIDRMask(ones, 32)),
					Mask: net.CIDRMask(ones, 32),
				})

			case *net.IPAddr:
				ip := value.IP.To4()
				if ip == nil {
					continue
				}

				// 没有掩码信息时，按单个地址处理。
				networks = append(networks, &net.IPNet{
					IP:   ip,
					Mask: net.CIDRMask(32, 32),
				})
			}
		}
	}

	return networks, nil
}

// overlapsAnyNetwork 判断 candidate 是否和已有网段重叠。
func overlapsAnyNetwork(candidate *net.IPNet, networks []*net.IPNet) bool {
	for _, network := range networks {
		if network == nil {
			continue
		}

		if cidrOverlap(candidate, network) {
			return true
		}
	}

	return false
}

// cidrOverlap 判断两个 CIDR 是否重叠。
func cidrOverlap(a, b *net.IPNet) bool {
	aIP := a.IP.To4()
	bIP := b.IP.To4()

	if aIP == nil || bIP == nil {
		return false
	}

	return a.Contains(bIP) || b.Contains(aIP)
}

func ipv4ToUint32(ip net.IP) uint32 {
	ip = ip.To4()
	return uint32(ip[0])<<24 |
		uint32(ip[1])<<16 |
		uint32(ip[2])<<8 |
		uint32(ip[3])
}

func uint32ToIPv4(value uint32) net.IP {
	return net.IPv4(
		byte(value>>24),
		byte(value>>16),
		byte(value>>8),
		byte(value),
	).To4()
}

const (
	tunSupernet   = "10.240.0.0/16"
	tunPoolPrefix = 24
)

func validateTunNetwork(cidr, clientIP, gateway string) (*net.IPNet, error) {
	prefix, err := netip.ParsePrefix(cidr)
	if err != nil || prefix.Bits() != tunPoolPrefix || prefix != prefix.Masked() || !netip.MustParsePrefix(tunSupernet).Contains(prefix.Addr()) {
		return nil, fmt.Errorf("对端返回了无效的 TUN 网段 %q", cidr)
	}
	client, clientErr := netip.ParseAddr(clientIP)
	host, hostErr := netip.ParseAddr(gateway)
	if clientErr != nil || hostErr != nil || !prefix.Contains(client) || !prefix.Contains(host) || client == host ||
		client.As4()[3] == 0 || client.As4()[3] == 255 || host.As4()[3] == 0 || host.As4()[3] == 255 {
		return nil, errors.New("对端返回了无效的 TUN 主机地址")
	}
	return &net.IPNet{IP: prefix.Addr().AsSlice(), Mask: net.CIDRMask(tunPoolPrefix, 32)}, nil
}
