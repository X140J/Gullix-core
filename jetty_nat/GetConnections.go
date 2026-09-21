package JettyNat

import "sort"

func (m *NatInfoManager) GetAllConnections() []*Info {
	var JettyInfos []*Info

	m.mu.Lock()
	for _, info := range m.jetty {
		JettyInfos = append(JettyInfos, info)
	}
	m.mu.Unlock()

	return JettyInfos
}

func (m *NatInfoManager) GetAllConnectionsOrderByName() []*Info {

	m.mu.Lock()
	JettyInfos := make([]*Info, 0, len(m.jetty))
	for _, info := range m.jetty {
		JettyInfos = append(JettyInfos, info)
	}
	m.mu.Unlock()

	sort.Slice(JettyInfos, func(i, j int) bool {
		return JettyInfos[i].Name < JettyInfos[j].Name
	})

	return JettyInfos
}

func (m *NatInfoManager) GetAllOnlineConnectionsOrderByName() []*Info {
	var JettyInfos []*Info

	m.mu.Lock()
	for _, info := range m.jetty {
		if info.Status == "Online" {
			JettyInfos = append(JettyInfos, info)
		}
	}
	m.mu.Unlock()

	sort.Slice(JettyInfos, func(i, j int) bool {
		return JettyInfos[i].Name < JettyInfos[j].Name
	})
	return JettyInfos
}
