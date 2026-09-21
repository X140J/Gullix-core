package JettyNat

func (info *Info) Reconnect() error {
	info.reconnectMu.Lock()
	defer info.reconnectMu.Unlock()

	info.mu.Lock()
	currentStatus := info.Status
	info.mu.Unlock()
	if currentStatus == "Online" {
		return nil
	}

	if info.master != nil {
		info.master.mu.Lock()
		masterStatus := info.master.Status
		info.master.mu.Unlock()

		if masterStatus == "Offline" {
			err := info.master.Reconnect()
			if err != nil {
				return err
			}
		}

		err := info.master.JettyConnect(info.Name)
		if err != nil {
			return err
		}
	} else {
		err := NatInfoMgr.DirectConnect(info.Addr)
		if err != nil {
			return err
		}
	}
	return nil
}
