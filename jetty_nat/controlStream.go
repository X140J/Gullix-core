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
	"net"
	"time"

	"core/jetty_grpc"
	"core/logger"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func (info *Info) startControlStream(ch chan error) error {
	go info.AcceptDataStream(ch)

	if info.Mod == 0 {
		err := info.EstablishControlClient()
		if err != nil {
			return err
		}

		go func() {
			err := info.acceptInfo(ch)
			if err != nil {
				logger.Sugar.Errorf("读取对端节点信息失败 (远端=%s): %v", info.GetName(), err)
			}
		}()
	}

	return nil
}

func (info *Info) EstablishControlClient() error {
	stream, err := info.quic.Conn.OpenStream()
	if err != nil {
		logger.Sugar.Errorf("打开控制流失败 (远端=%s): %v", info.GetName(), err)
		return err
	}

	_ = stream.SetWriteDeadline(time.Now().Add(peerHandshakeTimeout))
	_, err = stream.Write([]byte{0x01})
	if err != nil {
		abortDataStream(stream)
		return err
	}
	_ = stream.SetWriteDeadline(time.Time{})

	conn := &QuicStreamConn{Stream: stream, Session: info.quic.Conn}
	dialer := func(ctx context.Context, addr string) (net.Conn, error) { return conn, nil }

	grpcConn, err := grpc.NewClient("passthrough:///quic-control",
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		abortDataStream(stream)
		return err
	}
	context.AfterFunc(info.ctx, func() { _ = grpcConn.Close() })

	info.mu.Lock()
	info.grpcClient = jetty_grpc.NewControlServiceClient(grpcConn)
	info.mu.Unlock()
	return nil
}
