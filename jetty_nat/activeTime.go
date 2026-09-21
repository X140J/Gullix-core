package JettyNat

import "time"

func (info *Info) GetConnectActiveTime() time.Duration {
	return info.activeTime
}
