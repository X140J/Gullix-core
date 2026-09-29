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
	"encoding/binary"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"core/jetty_grpc"
	"core/logger"

	"github.com/quic-go/quic-go"
	"google.golang.org/grpc"
)

func (info *Info) AcceptDataStream(ch1 chan error) {
	for {
		stream, err := info.quic.Conn.AcceptStream(context.Background())
		if err != nil {
			logger.Sugar.Error("QUIC 接受流失败:", err)
			return
		}

		go func(s *quic.Stream) {
			// 读取 1 个字节的协议头
			header := make([]byte, 1)
			_, err := io.ReadFull(s, header)
			if err != nil {
				s.Close()
				return
			}

			if header[0] == 0x01 {
				info.quic.ControlStream = s
				logger.Sugar.Infoln("[INFO] 成功接受 Control stream (gRPC模式):", s.StreamID())

				// --- 这里是你原有的 Server 创建逻辑 ---
				conn := &QuicStreamConn{Stream: s, Session: info.quic.Conn}
				lis := NewSingleConnListener(conn)
				grpcServer := grpc.NewServer()
				jetty_grpc.RegisterControlServiceServer(grpcServer, &jettyControlServer{
					info: info,
				})

				go func() {
					if err := grpcServer.Serve(lis); err != nil && err.Error() != "listener closed" {
						logger.Sugar.Errorf("控制流 gRPC 引擎退出: %v", err)
					}
				}()

				if info.Mod != 0 && info.grpcClient == nil {
					go func() {
						// 稍微等 100ms，确保对方的 AcceptDataStream 已经完全就绪
						time.Sleep(100 * time.Millisecond)
						err := info.EstablishControlClient()
						if err != nil {
							logger.Sugar.Error("被动端反向建立 Client 失败: ", err)
							ch1 <- err
							return
						}
						logger.Sugar.Infoln("[INFO] 被动端已成功建立反向 gRPC Client！")
						go func() {
							err := info.acceptInfo(ch1)
							if err != nil {
								logger.Sugar.Errorf("Accept Info err: %s", err)
							}
						}()
					}()
				}
			} else if header[0] == 0x02 {
				// ==========================================
				// 🔵 收到 0x02：这是 Data 数据流！
				// ==========================================
				// 读取接下来的 8 个字节作为 StreamID (uint64)
				idBuf := make([]byte, 8)
				_, err := io.ReadFull(s, idBuf)
				if err != nil {
					s.Close()
					return
				}

				// 极速转换，0 内存分配！
				id := binary.BigEndian.Uint64(idBuf)
				logger.Sugar.Infof("接受数据流 User: %s ID: %v", info.Name, id)

				info.mu.Lock()
				ch, hasWaiter := info.quic.WaitStream[id]
				if hasWaiter {
					delete(info.quic.WaitStream, id)
				} else {
					info.quic.DataStream[id] = s
				}
				info.mu.Unlock()

				if hasWaiter {
					ch <- s
				}
			} else {
				logger.Sugar.Warnf("收到未知流协议头: %x", header[0])
				s.Close()
			}
		}(stream)
	}
}

func (info *Info) OpenDataStream() (*quic.Stream, uint64, error) {
	stream, err := info.quic.Conn.OpenStream()
	if err != nil {
		return nil, 0, err
	}
	id := info.quic.NewDataStreamID()

	stream.SetWriteDeadline(time.Now().Add(5 * time.Second))

	// 🌟 构建纯二进制握手包: 1字节头(0x02) + 8字节ID
	buf := make([]byte, 9)
	buf[0] = 0x02
	binary.BigEndian.PutUint64(buf[1:], id)

	_, err = stream.Write(buf)
	stream.SetWriteDeadline(time.Time{})

	if err != nil {
		stream.Close()
		return nil, 0, err
	}

	info.mu.Lock()
	ch, hasWaiter := info.quic.WaitStream[id]
	if hasWaiter {
		delete(info.quic.WaitStream, id)
	} else {
		info.quic.DataStream[id] = stream
	}
	info.mu.Unlock()

	// 在释放锁之后才向 channel 发送，避免死锁
	if hasWaiter {
		select {
		case ch <- stream:
		default:
			logger.Sugar.Warnf("Stream ID %d 建立成功，但无人接收，自动销毁", id)
			stream.Close()
		}
	}

	return stream, id, nil
}

func (q *QuicConnection) NewDataStreamID() uint64 {
	return atomic.AddUint64(&q.DataStreamID, 1)
}

// GetDataStream 保持不变
func (info *Info) GetDataStream(id uint64) (*quic.Stream, error) {
	info.mu.Lock()

	dataStream, ok := info.quic.DataStream[id]
	if ok {
		delete(info.quic.DataStream, id)
		info.mu.Unlock()
		return dataStream, nil
	}

	ch := make(chan *quic.Stream, 1)
	info.quic.WaitStream[id] = ch

	info.mu.Unlock()

	select {
	case stream := <-ch:
		return stream, nil
	case <-time.After(5 * time.Second):
		return nil, fmt.Errorf("stream timeout")
	}
}
