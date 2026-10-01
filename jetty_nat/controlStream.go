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
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"time"

	"core/jetty_grpc"
	"core/logger"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Msg struct {
	ChID     uint64
	Type     string          `json:"type"`
	Success  bool            `json:"success"`
	StreamID uint64          `json:"streamID"`
	Message  string          `json:"message,omitempty"`
	Data     json.RawMessage `json:"data,omitempty"`
}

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
				logger.Sugar.Errorf("Accept Info err: %s", err)
			}
		}()
	}

	return nil
}

func (info *Info) EstablishControlClient() error {
	stream, err := info.quic.Conn.OpenStream()
	if err != nil {
		logger.Sugar.Error("打开控制流失败:", err)
		return err
	}

	_, err = stream.Write([]byte{0x01})
	if err != nil {
		return err
	}

	conn := &QuicStreamConn{Stream: stream, Session: info.quic.Conn}
	dialer := func(ctx context.Context, addr string) (net.Conn, error) { return conn, nil }

	grpcConn, err := grpc.NewClient("passthrough:///quic-control",
		grpc.WithContextDialer(dialer),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
		grpc.WithTimeout(5*time.Second),
	)
	if err != nil {
		return err
	}

	info.grpcClient = jetty_grpc.NewControlServiceClient(grpcConn)
	return nil
}

// ControlStreamSendMsg todo:将请求传输统一为grpc模式
func (info *Info) ControlStreamSendMsg(msg Msg) error {
	if info.Status == "Offline" {
		return fmt.Errorf("status Error")
	}

	err := json.NewEncoder(info.quic.ControlStream).Encode(msg)
	if err != nil {
		return err
	}
	return nil
}

// ControlStreamRequest 向目标请求回复 todo:将请求传输统一为grpc模式
func (info *Info) ControlStreamRequest(msg Msg) (req Msg, err error) {
	if info.Status == "Offline" {
		return Msg{}, errors.New("status Error")
	}
	if info.grpcClient == nil {
		return Msg{}, errors.New("gRPC 服务不存在")
	}
	r, err := info.grpcClient.SendCommand(context.Background(), &jetty_grpc.ControlMsg{
		Type:    msg.Type,
		Success: msg.Success,
		Message: msg.Message,
		Data:    msg.Data,
	})
	if err != nil {
		return Msg{}, err
	}
	return Msg{
		Type:    r.Type,
		Success: r.Success,
		Message: r.Message,
		Data:    r.Data,
	}, nil
}
