package JettyNat

import (
	"encoding/json"
	"fmt"

	"core/logger"
)

const ForwardName = "ForwardName"

func (info *Info) OpenForward(forward *Forward) error {

	msg := Msg{
		ChID:    0,
		Type:    ForwardTYPE,
		Success: true,
		Message: "forward request",
		Data:    nil,
	}

	forward.Master = true
	payload, _ := json.Marshal(forward)
	msg.Data = payload

	err := info.ControlStreamSendMsg(msg)
	if err != nil {
		return err
	}

	forward.Master = false
	err = info.StartForward(forward)
	if err != nil {
		logger.Sugar.Error(err)
		return err
	}

	return nil
}

func (info *Info) SendOpenForwardName(name string, RAddr string) (bool, error) {
	if !IsValidIPPort(RAddr) {
		return false, fmt.Errorf("地址不合法:%s", RAddr)
	}
	_, ok := info.Forwards[name]
	if ok {
		return false, fmt.Errorf("已有正在转发的同名，同对象服务:%s", name)
	}

	msg := Msg{
		Type:    ForwardName,
		Message: name,
	}
	payload, _ := json.Marshal(RAddr)
	msg.Data = payload

	req, err := info.ControlStreamRequest(msg)
	if err != nil {
		logger.Sugar.Error(err)
		return false, err
	}
	if !req.Success {
		return false, fmt.Errorf("[ERROR] SendOpenForwardName err: %s", req.Message)
	}

	return true, nil

}

func (info *Info) SendOpenForwardByLAddrProto(LAddr string, Proto string, RAddr string) (bool, error) {
	if !IsValidIPPort(RAddr) {
		return false, fmt.Errorf("地址不合法:%s", RAddr)
	}

	name := fmt.Sprintf("%s|%s|%s", info.Name, LAddr, Proto)
	_, ok := info.Forwards[name]
	if ok {
		return false, fmt.Errorf("已有正在转发的同名，同对象服务:%s", name)
	}

	msg := Msg{
		Type:    "ForwardServerByLAddrProto",
		Message: name,
	}
	payload, _ := json.Marshal(RAddr)
	msg.Data = payload

	req, err := info.ControlStreamRequest(msg)
	if err != nil {
		logger.Sugar.Error(err)
		return false, err
	}
	if !req.Success {
		return false, fmt.Errorf("[ERROR] SendOpenForwardName err: %s", req.Message)
	}

	return true, nil

}
