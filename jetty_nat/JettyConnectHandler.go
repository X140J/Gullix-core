package JettyNat

import (
	"encoding/json"
	"time"

	"core/logger"
)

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
