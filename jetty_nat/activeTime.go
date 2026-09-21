package JettyNat

import "time"

func (info *Info) GetConnectActiveTime() time.Duration {
	info.mu.Lock()
	defer info.mu.Unlock()
	return info.activeTime
}
