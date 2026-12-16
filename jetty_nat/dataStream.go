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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (info *Info) AcceptDataStream(ch1 chan error) {
	pendingHeaders := make(chan struct{}, 4)
	for {
		stream, err := info.quic.Conn.AcceptStream(info.ctx)
		if err != nil {
			var appErr *quic.ApplicationError
			var idleErr *quic.IdleTimeoutError
			var resetErr *quic.StatelessResetError
			switch {
			case errors.Is(err, context.Canceled):
				return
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

		pending := !info.peerAuthorized()
		if pending {
			select {
			case pendingHeaders <- struct{}{}:
			default:
				abortDataStream(stream)
				continue
			}
		}
		go func(s *quic.Stream) {
			if pending {
				defer func() { <-pendingHeaders }()
			}
			_ = s.SetReadDeadline(time.Now().Add(peerHandshakeTimeout))
			var header [1]byte
			if _, err := io.ReadFull(s, header[:]); err != nil {
				abortDataStream(s)
				return
			}

			if header[0] == 0x01 {
				info.mu.Lock()
				if info.quic.ControlStream != nil {
					info.mu.Unlock()
					abortDataStream(s)
					return
				}
				info.quic.ControlStream = s
				info.mu.Unlock()
				_ = s.SetReadDeadline(time.Time{})
				logger.Sugar.Infoln("[INFO] 成功接受 Control stream (gRPC模式):", s.StreamID())

				conn := &QuicStreamConn{Stream: s, Session: info.quic.Conn}
				lis := NewSingleConnListener(conn)

				grpcServer := grpc.NewServer(
					grpc.UnaryInterceptor(info.requirePeerApproval),
					grpc.StreamInterceptor(info.requirePeerStreamApproval),
					grpc.MaxConcurrentStreams(128),
				)
				context.AfterFunc(info.ctx, grpcServer.Stop)
				jetty_grpc.RegisterControlServiceServer(grpcServer, &jettyControlServer{
					info: info,
				})

				go func() {
					if err := grpcServer.Serve(lis); err != nil && info.ctx.Err() == nil && !errors.Is(err, grpc.ErrServerStopped) {
						logger.Sugar.Errorf("控制流 gRPC 引擎退出: %v", err)
					}
				}()

				if info.Mod != 0 {
					go func() {
						if err := info.EstablishControlClient(); err != nil {
							ch1 <- err
							return
						}
						if err := info.acceptInfo(ch1); err != nil {
							logger.Sugar.Errorf("读取对端节点信息失败 (远端=%s): %v", info.GetName(), err)
						}
					}()
				}
			} else if header[0] == 0x02 && info.peerAuthorized() {
				var idBuf [8]byte
				if _, err := io.ReadFull(s, idBuf[:]); err != nil {
					abortDataStream(s)
					return
				}
				_ = s.SetReadDeadline(time.Time{})
				info.deliverDataStream(binary.BigEndian.Uint64(idBuf[:]), s)
			} else {
				abortDataStream(s)
			}
		}(stream)
	}
}

func (info *Info) peerAuthorized() bool {
	return info != nil && info.authorized.Load() && info.ctx != nil && info.ctx.Err() == nil
}

func (info *Info) requirePeerApproval(ctx context.Context, request any, method *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	switch method.FullMethod {
	case jetty_grpc.ControlService_GetPeerInfo_FullMethodName,
		jetty_grpc.ControlService_AuthChallenge_FullMethodName,
		jetty_grpc.ControlService_AwaitPeerApproval_FullMethodName:
	default:
		if !info.peerAuthorized() {
			return nil, status.Error(codes.FailedPrecondition, "对端身份尚未准入")
		}
	}
	return handler(ctx, request)
}

func (info *Info) requirePeerStreamApproval(service any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	if !info.peerAuthorized() {
		return status.Error(codes.FailedPrecondition, "对端身份尚未准入")
	}
	return handler(service, stream)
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
