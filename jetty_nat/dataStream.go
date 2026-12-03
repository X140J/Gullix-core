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
	"errors"

	"io"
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
			var appErr *quic.ApplicationError
			var idleErr *quic.IdleTimeoutError
			var resetErr *quic.StatelessResetError
			switch {
			case errors.Is(err, io.EOF):
				logger.Sugar.Infof("QUIC 接受流已退出（连接正常结束）")
			case errors.As(err, &appErr):
				// APPLICATION_ERROR 是双方主动关闭连接的正常路径，不应报 WARN 制造误判。
				who := "本地"
				if appErr.Remote {
					who = "对端"
				}
				logger.Sugar.Infof("QUIC 接受流已结束：%s主动关闭连接 (错误码=%d)", who, appErr.ErrorCode)
			case errors.As(err, &idleErr):
				logger.Sugar.Warnf("QUIC 接受流超时：连接空闲超时未收到心跳，%s 可能已掉线", info.GetName())
			case errors.As(err, &resetErr):
				logger.Sugar.Warnf("QUIC 接受流中断：收到无状态重置，%s 可能已重启或链路丢包严重", info.GetName())
			default:
				logger.Sugar.Warnf("QUIC 接受流失败 (远端=%s): %v", info.GetName(), err)
			}
			return
		}

		go func(s *quic.Stream) {
			header := make([]byte, 1)
			_, err := io.ReadFull(s, header)
			if err != nil {
				s.Close()
				return
			}

			if header[0] == 0x01 {
				info.quic.ControlStream = s
				logger.Sugar.Infoln("[INFO] 成功接受 Control stream (gRPC模式):", s.StreamID())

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
							logger.Sugar.Errorf("被动端反向建立 gRPC 客户端失败 (远端=%s): %v", info.GetName(), err)
							ch1 <- err
							return
						}
						logger.Sugar.Infoln("[INFO] 被动端已成功建立反向 gRPC Client！")
						go func() {
							err := info.acceptInfo(ch1)
							if err != nil {
								logger.Sugar.Errorf("读取对端节点信息失败 (远端=%s): %v", info.GetName(), err)
							}
						}()
					}()
				}
			} else if header[0] == 0x02 {
				idBuf := make([]byte, 8)
				_, err := io.ReadFull(s, idBuf)
				if err != nil {
					s.Close()
					return
				}

				id := binary.BigEndian.Uint64(idBuf)
				logger.Sugar.Infof("接受数据流 User: %s ID: %v", info.Name, id)

				info.deliverDataStream(id, s)
			} else {
				logger.Sugar.Warnf("收到未知流协议头: %x", header[0])
				s.Close()
			}
		}(stream)
	}
}

func (info *Info) OpenDataStream() (*quic.Stream, uint64, error) {
	return info.openDataStream(info.ctx)
}

func (info *Info) openDataStream(ctx context.Context) (*quic.Stream, uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	stream, err := info.quic.Conn.OpenStream()
	if err != nil {
		return nil, 0, err
	}
	id := info.quic.NewDataStreamID()
	stop := context.AfterFunc(ctx, func() { abortDataStream(stream) })
	defer stop()

	stream.SetWriteDeadline(time.Now().Add(5 * time.Second))

	// 🌟 构建纯二进制握手包: 1字节头(0x02) + 8字节ID
	buf := make([]byte, 9)
	buf[0] = 0x02
	binary.BigEndian.PutUint64(buf[1:], id)

	_, err = stream.Write(buf)
	stream.SetWriteDeadline(time.Time{})

	if err != nil {
		abortDataStream(stream)
		return nil, 0, err
	}
	if !stop() || ctx.Err() != nil {
		abortDataStream(stream)
		return nil, 0, ctx.Err()
	}
	return stream, id, nil
}

func abortDataStream(stream *quic.Stream) {
	stream.CancelRead(0)
	stream.CancelWrite(0)
}

func (info *Info) deliverDataStream(id uint64, stream *quic.Stream) {
	info.mu.Lock()
	if ch, ok := info.quic.WaitStream[id]; ok {
		delete(info.quic.WaitStream, id)
		ch <- stream // 缓冲大小为 1，交付与取消在同一把锁下完成。
		info.mu.Unlock()
		return
	}
	info.quic.DataStream[id] = stream
	info.mu.Unlock()
	// 迟到且无人认领的流不能一直保留在连接的索引里。
	time.AfterFunc(5*time.Second, func() {
		info.mu.Lock()
		unclaimed := info.quic.DataStream[id] == stream
		if unclaimed {
			delete(info.quic.DataStream, id)
		}
		info.mu.Unlock()
		if unclaimed {
			abortDataStream(stream)
		}
	})
}

func (q *QuicConnection) NewDataStreamID() uint64 {
	return q.DataStreamID.Add(1)
}

// GetDataStream 取得对应data stream
func (info *Info) GetDataStream(id uint64) (*quic.Stream, error) {
	return info.getDataStream(info.ctx, id)
}

func (info *Info) getDataStream(ctx context.Context, id uint64) (*quic.Stream, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	info.mu.Lock()

	dataStream, ok := info.quic.DataStream[id]
	if ok {
		delete(info.quic.DataStream, id)
		info.mu.Unlock()
		return dataStream, nil
	}

	if _, waiting := info.quic.WaitStream[id]; waiting {
		info.mu.Unlock()
		return nil, errors.New("stream already has a waiter")
	}
	ch := make(chan *quic.Stream, 1)
	info.quic.WaitStream[id] = ch

	info.mu.Unlock()

	select {
	case stream := <-ch:
		if err := ctx.Err(); err != nil {
			abortDataStream(stream)
			return nil, err
		}
		return stream, nil
	case <-ctx.Done():
		info.mu.Lock()
		if info.quic.WaitStream[id] == ch {
			delete(info.quic.WaitStream, id)
		}
		select {
		case stream := <-ch:
			abortDataStream(stream)
		default:
		}
		info.mu.Unlock()
		return nil, ctx.Err()
	}
}
