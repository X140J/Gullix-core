package JettyNat

import (
	"errors"
	"fmt"

	"core/logger"
)

func (info *Info) Remove() error {
	_ = info.Close()

	m := GetManager()
	if m == nil {
		return errors.New("get jettyMgr filed")
	}

	// 必须持锁删除：m.jetty 同时被查询接口遍历，无锁 delete 会 fatal
	m.mu.Lock()
	delete(m.jetty, info.Addr.String())
	m.mu.Unlock()
	return nil
}

func (info *Info) Close() error {
	if info.GetStatus() == "Offline" {
		return fmt.Errorf("already offline")
	}

	err := info.quic.Conn.CloseWithError(0, "close")
	if err != nil {
		logger.Sugar.Error(err)
	}
	return nil
}
