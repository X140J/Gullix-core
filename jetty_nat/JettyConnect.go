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
	"fmt"
	"net"
	"time"

	"core/jetty_grpc"
	"core/logger"

	"github.com/quic-go/quic-go"
)

type JettConnectMethod struct {
	TargetID  string    `json:"targetID"`
	TagetAddr string    `json:"tagetAddr"`
	Time      time.Time `json:"time"`
}

func (i *JettConnectMethod) ToAddr() (net.Addr, error) {
	addr, err := net.ResolveUDPAddr("udp", i.TagetAddr)
	if err != nil {
		return nil, err
	}

	return addr, nil
}

// JettyConnect Jetty对穿连接,返回连接quic的conn
func JettyConnect(ctx context.Context, jt *Info, targetID string) (*quic.Conn, error) {
	req, err := jt.grpcClient.ToJettyConnect(context.Background(), &jetty_grpc.ToJettyConnectRequest{TargetName: targetID})
	if err != nil {
		return nil, err
	}
	addr, err := net.ResolveUDPAddr("udp", req.Addr)
	if err != nil {
		return nil, err
	}
	go sendPackage(addr)

	WaitNextSecond()
	conn, err := DirectConnect(ctx, addr)
	if err != nil {
		return nil, err
	}
	logger.Sugar.Infoln("Jetty connected:", conn.RemoteAddr())

	return conn, nil
}

func (info *Info) JettyConnect(to string) error {
	// 注意：这里必须用独立变量名，不能遮蔽接收者 info，
	// 否则下面传给 JettyConnect 的将是目标节点而不是本节点
	if target, ok := NatInfoMgr.GetByName(to); ok {
		if target.GetStatus() == "Online" {
			return fmt.Errorf("已连接同名对象")
		}
	}

	conn, err := JettyConnect(context.Background(), info, to)
	if err != nil {
		return err
	}

	logger.Sugar.Infoln("jetty connect addr :", conn.RemoteAddr())

	_, err = NatInfoMgr.Register(conn, 2, info)
	if err != nil {
		return err
	}

	return nil
}

func JettyConnectHandler(msg Msg, info *Info) Msg {

	req := Msg{
		ChID:    msg.ChID,
		Type:    Response,
		Success: false,
		Message: "Connect",
	}

	var reqInfo JettConnectMethod

	err := json.Unmarshal(msg.Data, &reqInfo)
	if err != nil {
		req.Message = "协议错误"
		return req
	}
	logger.Sugar.Info(reqInfo)

	tagetInfo, ok := NatInfoMgr.GetByName(reqInfo.TargetID)
	if !ok {
		req.Message = "未找到对象"
		return req
	}

	tagetReq, err := tagetInfo.ControlStreamRequest(connectMsg(info))
	if err != nil {
		logger.Sugar.Error(err)
		req.Message = "对象无响应"
		return req
	}
	if tagetReq.Success {
		req.Success = true
		req.Message = tagetReq.Message
	}

	payload, _ := json.Marshal(JettConnectMethod{
		Time:      time.Now(),
		TargetID:  tagetInfo.Name,
		TagetAddr: tagetInfo.Addr.String(),
	})

	req.Data = payload

	return req
}

func connectMsg(info *Info) Msg {

	payload, _ := json.Marshal(JettConnectMethod{
		TargetID:  info.Name,
		TagetAddr: info.Addr.String(),
		Time:      time.Now(),
	})

	return Msg{
		Type:    JettyConnectRequestType,
		Success: true,
		Message: "JettyConnectRequest",
		Data:    payload,
	}
}

func jettyConnectionsMsg(msg Msg) Msg {
	list := NatInfoMgr.GetAllOnlineConnectionsOrderByName()

	var nameList []string

	for _, v := range list {
		nameList = append(nameList, v.GetName())
	}

	marshal, err := json.Marshal(nameList)
	if err != nil {
		return Msg{
			ChID:     msg.ChID,
			Type:     Response,
			Success:  false,
			StreamID: 0,
			Message:  "",
			Data:     nil,
		}
	}

	return Msg{
		ChID:     msg.ChID,
		Type:     Response,
		Success:  true,
		StreamID: 0,
		Message:  "",
		Data:     marshal,
	}
}

func (info *Info) GetConnectionsList() []string {
	msg := Msg{
		Type: "JettyConnectionsMsg",
	}

	request, err := info.ControlStreamRequest(msg)
	if err != nil {
		return nil
	}
	var list []string

	err = json.Unmarshal(request.Data, &list)
	if err != nil {
		return nil
	}

	return list
}

func JettyConnectRequestHandler(info *Info, msg Msg) Msg {
	var tagetInfo JettConnectMethod

	req := Msg{
		ChID:    msg.ChID,
		Type:    Response,
		Success: true,
		Message: "Accept Ready",
		Data:    nil,
	}

	_ = json.Unmarshal(msg.Data, &tagetInfo)

	logger.Sugar.Infoln("收到连接信息：", tagetInfo)

	addr, err := tagetInfo.ToAddr()
	if err != nil {
		req.Success = false
		req.Message = "Unknown Addr"
		return req
	}

	go sendPackage(addr)

	return req
}

func sendPackage(addr net.Addr) {

	WaitNextSecond()

	logger.Sugar.Infoln("start send package", addr)
	i := 0
	for i < 5 {
		i++
		WaitNextSecond()
		_, err := NatInfoMgr.QUICTransport.Conn.WriteTo([]byte("hello"), addr)
		if err != nil {
			logger.Sugar.Error(err)
		}
	}
}

// WaitNextSecond 等待到下一整数秒
func WaitNextSecond() {
	now := time.Now()
	next := now.Truncate(time.Second).Add(time.Second)
	time.Sleep(time.Until(next))
}
