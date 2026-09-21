package JettyNat

import (
	"encoding/json"
	"log"
	"strings"
)

func JettyForwardHandler(info *Info, msg Msg) error {
	var ForwardMsg *Forward
	_ = json.Unmarshal(msg.Data, &ForwardMsg)

	err := info.StartForward(ForwardMsg)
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
	var RAddr string
	_ = json.Unmarshal(msg.Data, &RAddr)
	args := strings.Split(msg.Message, "|")
	err := info.startForwardByAddrProto(args[1], args[2], RAddr)
	if err != nil {
		return err
	}
	return nil
}
