/*
Copyright (C) 2026 X140J

This program is free software; you can redistribute it and/or modify
it under the terms of the GNU General Public License as published by
the Free Software Foundation; either version 2 of the License, or
(at your option) any later version.
*/

package JettyNat

import (
	"net"
	"sync/atomic"
)

// TrafficMonitorConn 流量监控包装器
type TrafficMonitorConn struct {
	net.PacketConn        // 嵌套原生 UDP 连接
	txBytes        uint64 // 累计发送字节
	rxBytes        uint64 // 累计接收字节
}

type CurrentSpeed struct {
	CurrentRxSpeed uint64 // 当前下载速度 (Bytes/s)
	CurrentTxSpeed uint64 // 当前上传速度 (Bytes/s)
}

// ReadFrom 拦截接收动作，统计字节
func (c *TrafficMonitorConn) ReadFrom(p []byte) (n int, addr net.Addr, err error) {
	n, addr, err = c.PacketConn.ReadFrom(p)
	if n > 0 {
		// 使用原子操作保证并发安全
		atomic.AddUint64(&c.rxBytes, uint64(n))
	}
	return
}

// WriteTo 拦截发送动作，统计字节
func (c *TrafficMonitorConn) WriteTo(p []byte, addr net.Addr) (n int, err error) {
	n, err = c.PacketConn.WriteTo(p, addr)
	if n > 0 {
		atomic.AddUint64(&c.txBytes, uint64(n))
	}
	return
}

// GetAndReset 获取当前累计的流量，并清零 (用于每秒定时计算速度)
func (c *TrafficMonitorConn) GetAndReset() (rx uint64, tx uint64) {
	rx = atomic.SwapUint64(&c.rxBytes, 0)
	tx = atomic.SwapUint64(&c.txBytes, 0)
	return rx, tx
}
