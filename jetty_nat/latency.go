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
	"core/jetty_grpc"
	"fmt"
	"net"
	"net/netip"
	"time"
)

// MeasureTCPLatency 测量一次 TCP 建连耗时，连接成功后立即关闭，不发送业务数据。
// address 使用 ip:port 格式，IPv6 使用 [ip]:port；目标端口必须监听 TCP。
// 仅接受 IP 字面量和 1–65535 的数字端口，避免将 DNS 查询计入延迟。
// timeout 为本次探测的超时，ctx 可以提前取消探测或设置更短的截止时间。
// ctx 不能为 nil，timeout 必须大于 0。
// 返回值包含本机调度和 TCP 握手耗时，不包含 TLS 握手或业务响应时间。
// 耗时低于系统计时精度时可能为 0；是否成功应以 err == nil 判断。
// 探测失败时返回 0 和错误，失败耗时不应作为有效延迟。
func MeasureTCPLatency(ctx context.Context, address string, timeout time.Duration) (time.Duration, error) {
	if ctx == nil {
		return 0, fmt.Errorf("measure TCP latency: context must not be nil")
	}
	if timeout <= 0 {
		return 0, fmt.Errorf("measure TCP latency: timeout must be positive")
	}
	endpoint, err := netip.ParseAddrPort(address)
	if err != nil {
		return 0, fmt.Errorf("measure TCP latency: invalid ip:port %q: %w", address, err)
	}
	if endpoint.Port() == 0 {
		return 0, fmt.Errorf("measure TCP latency: port must be between 1 and 65535")
	}
	dialer := net.Dialer{Timeout: timeout}
	start := time.Now()
	conn, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return 0, fmt.Errorf("measure TCP latency to %q: %w", address, err)
	}
	latency := time.Since(start)
	_ = conn.Close()
	return latency, nil
}

// MeasureLatency 通过现有控制连接发起一次 Test RPC，测量本机到该 Info 的应用层 RTT。
// 耗时包含控制流传输、排队、对端处理和中继路径（如有），不代表单向延迟。
// 首次 RPC 还可能包含控制流的 gRPC 初始化耗时；不会新建 QUIC 连接。
// ctx 不能为 nil，timeout 必须大于 0；失败时返回 0 和错误。
// 成功时耗时可能低于计时精度而为 0，应使用 err == nil 判断是否成功。
func (info *Info) MeasureLatency(ctx context.Context, timeout time.Duration) (time.Duration, error) {
	if info == nil {
		return 0, fmt.Errorf("measure peer latency: Info must not be nil")
	}
	if ctx == nil {
		return 0, fmt.Errorf("measure peer latency: context must not be nil")
	}
	if timeout <= 0 {
		return 0, fmt.Errorf("measure peer latency: timeout must be positive")
	}
	info.mu.Lock()
	client := info.grpcClient
	info.mu.Unlock()
	if client == nil {
		return 0, fmt.Errorf("measure peer latency: control client is not initialized")
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("measure peer latency: %w", err)
	}
	start := time.Now()
	response, err := client.Test(ctx, &jetty_grpc.BaseRespown{})
	latency := time.Since(start)
	if err != nil {
		if ctx.Err() != nil {
			return 0, fmt.Errorf("measure peer latency: %w", ctx.Err())
		}
		return 0, fmt.Errorf("measure peer latency: %w", err)
	}
	if response == nil || !response.Success {
		return 0, fmt.Errorf("measure peer latency: peer did not acknowledge probe")
	}
	return latency, nil
}
