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
	"errors"
	"net"
	"time"

	"github.com/quic-go/quic-go"
)

// QuicStreamConn 将 QUIC 流包装成标准库的 net.Conn
type QuicStreamConn struct {
	*quic.Stream
	Session *quic.Conn
}

func (q *QuicStreamConn) LocalAddr() net.Addr  { return q.Session.LocalAddr() }
func (q *QuicStreamConn) RemoteAddr() net.Addr { return q.Session.RemoteAddr() }
func (q *QuicStreamConn) SetDeadline(t time.Time) error {
	q.Stream.SetReadDeadline(t)
	q.Stream.SetWriteDeadline(t)
	return nil
}

// SetReadDeadline 和 SetWriteDeadline 可以直接复用底层 Stream 的方法

// singleConnListener 伪装成一个 net.Listener
// 它在第一次被 Accept() 时交出我们的 QUIC Stream，之后就陷入沉睡
type singleConnListener struct {
	conn net.Conn
	used chan struct{}
}

// NewSingleConnListener 实例化伪装监听器
func NewSingleConnListener(c net.Conn) net.Listener {
	return &singleConnListener{
		conn: c,
		used: make(chan struct{}),
	}
}

// Accept 是 gRPC Serve 内部会死循环调用的方法
func (s *singleConnListener) Accept() (net.Conn, error) {
	select {
	case <-s.used:
		// 如果已经被取走过一次了，我们就让它永远阻塞在这里。
		// 这样 gRPC 的主循环就不会退出，而是安心在后台处理我们刚刚交出去的那个连接
		<-make(chan struct{})
		return nil, errors.New("listener closed") // 实际上这行永远不会执行到
	default:
		// 第一次调用：把我们的 QUIC 伪装连接交出去！并关闭通道标记为已使用
		close(s.used)
		return s.conn, nil
	}
}

func (s *singleConnListener) Close() error {
	return s.conn.Close()
}

func (s *singleConnListener) Addr() net.Addr {
	return s.conn.LocalAddr()
}
