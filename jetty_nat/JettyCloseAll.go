package JettyNat

func (m *NatInfoManager) CloseAllConnection() {
	infos := m.GetAllConnections()
	for _, v := range infos {
		v.Close()
	}
	return
}

func (m *NatInfoManager) CloseByName(name string) {
	info, ok := m.GetByName(name)
	if ok {
		info.Close()
	}
}
