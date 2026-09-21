package JettyNat

import (
	"encoding/json"
	"net"
	"time"

	log "core/logger"
)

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

	log.Sugar.Infoln("收到连接信息：", tagetInfo)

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

	log.Sugar.Infoln("start send package", addr)
	i := 0
	for i < 5 {
		i++
		WaitNextSecond()
		_, err := NatInfoMgr.QUICTransport.Conn.WriteTo([]byte("hello"), addr)
		if err != nil {
			log.Sugar.Error(err)
		}
	}
}

// WaitNextSecond 等待到下一整数秒
func WaitNextSecond() {
	now := time.Now()
	next := now.Truncate(time.Second).Add(time.Second)
	time.Sleep(time.Until(next))
}
