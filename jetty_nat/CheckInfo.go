package JettyNat

import "core/logger"

func (info *Info) checkInfo() (err error) {
	err = info.verifyRemoteIdentity()
	if err != nil {
		logger.Sugar.Error(err)
		return err
	}

	return nil
}
