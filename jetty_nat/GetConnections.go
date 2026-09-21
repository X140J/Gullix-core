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

	// Name 由 info.mu 保护，排序必须在锁外通过 GetName 读取
	sort.Slice(JettyInfos, func(i, j int) bool {
		return JettyInfos[i].GetName() < JettyInfos[j].GetName()
	})

	return JettyInfos
}

func (m *NatInfoManager) GetAllOnlineConnectionsOrderByName() []*Info {
	m.mu.Lock()
	all := make([]*Info, 0, len(m.jetty))
	for _, info := range m.jetty {
		all = append(all, info)
	}
	m.mu.Unlock()

	// Status 由 info.mu 保护，不能持 m.mu 读取，否则与心跳协程竞争
	JettyInfos := make([]*Info, 0, len(all))
	for _, info := range all {
		if info.GetStatus() == "Online" {
			JettyInfos = append(JettyInfos, info)
		}
	}

	sort.Slice(JettyInfos, func(i, j int) bool {
		return JettyInfos[i].GetName() < JettyInfos[j].GetName()
	})
	return JettyInfos
}
