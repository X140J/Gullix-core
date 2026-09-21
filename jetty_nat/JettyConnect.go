package JettyNat

import (
	"context"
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
