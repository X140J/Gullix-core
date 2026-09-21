package JettyNat

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
)

func JettyForwardHandler(info *Info, msg Msg) error {
	if info == nil {
		return errors.New("内部错误：连接对象为空")
	}

	var forwardMsg *Forward
	if err := json.Unmarshal(msg.Data, &forwardMsg); err != nil {
		return fmt.Errorf("解析转发参数失败: %w", err)
	}
	if forwardMsg == nil {
		return errors.New("转发参数为空")
	}
	// 对端可以构造任意载荷，必须在这里拦住非法参数，否则后面会空指针/起非法监听
	if forwardMsg.Info.Proto != "tcp" && forwardMsg.Info.Proto != "udp" {
		return fmt.Errorf("非法的转发协议: %q", forwardMsg.Info.Proto)
	}
	if !IsValidIPPort(forwardMsg.Info.LAddr) {
		return fmt.Errorf("非法的本地监听地址: %q", forwardMsg.Info.LAddr)
	}
	if forwardMsg.Info.RAddr == "" {
		return errors.New("远端地址为空")
	}
	if forwardMsg.Name == "" {
		return errors.New("转发名称为空")
	}

	err := info.StartForward(forwardMsg)
	if err != nil {
		log.Println(err)
		return err
	}

	return err
}

func JettForwardByNameHandler(info *Info, msg Msg) error {
	var RAddr string
	_ = json.Unmarshal(msg.Data, &RAddr)

	err := info.startForwardByName(msg.Message, RAddr)
	if err != nil {
		return err
	}
	return nil
}

func JettForwardByLAddrProtoHandler(info *Info, msg Msg) error {
	if info == nil {
		return errors.New("内部错误：连接对象为空")
	}

	var RAddr string
	if err := json.Unmarshal(msg.Data, &RAddr); err != nil {
		return fmt.Errorf("解析远端地址失败: %w", err)
	}
	if RAddr == "" {
		return errors.New("远端地址为空")
	}

	// message 形如 "节点名|监听地址|协议"，必须是 3 段，否则 args[1]/args[2] 会下标越界
	args := strings.Split(msg.Message, "|")
	if len(args) != 3 || args[1] == "" || args[2] == "" {
		return fmt.Errorf("非法的转发标识: %q", msg.Message)
	}

	err := info.startForwardByAddrProto(args[1], args[2], RAddr)
	if err != nil {
		return err
	}
	return nil
}
