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
	"fmt"
	"net"
	"sync"
)

// IPPool 管理虚拟局域网的 IP 地址分配
type IPPool struct {
	mu sync.Mutex // 读写锁，保证并发安全

	subnet     *net.IPNet        // 子网范围，例如 192.168.90.0/24
	gateway    net.IP            // 网关 IP，通常是服务端的 IP (如 192.168.90.1)
	freeIPs    []net.IP          // 当前可用的 IP 队列
	usedIPs    map[string]net.IP // 记录被哪个客户端占用了 [ClientID -> IP]
	ipToClient map[string]string // 反向查找 [IP -> ClientID]
}

// NewIPPool 初始化一个 IP 池
// cidr: "192.168.90.0/24", gateway: "192.168.90.1"
func NewIPPool(cidr string, gatewayStr string) (*IPPool, error) {
	gateway := net.ParseIP(gatewayStr)
	ip, ipNet, err := net.ParseCIDR(cidr)
	if err != nil {
		return nil, err
	}

	pool := &IPPool{
		subnet:     ipNet,
		gateway:    gateway,
		freeIPs:    make([]net.IP, 0),
		usedIPs:    make(map[string]net.IP),
		ipToClient: make(map[string]string),
	}

	// 提前把 /24 网段里的所有可用 IP 放进池子里 (跳过网络号.0 和 广播号.255)
	for i := ip.Mask(ipNet.Mask); ipNet.Contains(i); incIP(i) {
		// 跳过网络号本身、广播地址、以及网关地址
		if i[len(i)-1] == 0 || i[len(i)-1] == 255 || i.Equal(gateway) {
			continue
		}
		// 必须拷贝一份 IP，因为 incIP 会修改底层数组
		dupIP := make(net.IP, len(i))
		copy(dupIP, i)
		pool.freeIPs = append(pool.freeIPs, dupIP)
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
