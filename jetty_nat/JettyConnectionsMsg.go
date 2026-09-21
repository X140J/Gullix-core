package JettyNat

import (
	"encoding/json"
)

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
