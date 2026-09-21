package JettyNat

import (
	"fmt"

	"core/logger"
)

func (info *Info) Remove() error {
	err := info.Close()
	if err != nil {
		return err
	}

	m := GetManager()
	if m == nil {
		return err
	}

	// 必须持锁删除：m.jetty 同时被查询接口遍历，无锁 delete 会 fatal
	m.mu.Lock()
	delete(m.jetty, info.Addr.String())
	m.mu.Unlock()
	return err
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
