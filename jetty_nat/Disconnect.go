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
	delete(NatInfoMgr.jetty, info.Addr.String())
	return err
}

func (info *Info) Close() error {
	if info.Status == "Offline" {
		return fmt.Errorf("already offline")
	}

	err := info.quic.Conn.CloseWithError(0, "close")
	if err != nil {
		logger.Sugar.Error(err)
	}
	return nil
}
