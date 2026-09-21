package JettyNat

import "core/core_grpc"

// InfoDTO 是专门用于 JSON 传输和 UI 绑定的“脱水版”结构体
// 它只包含基础数据类型 (string, int 等)，极其安全
type InfoDTO struct {
	Name        string `json:"name"`
	Status      string `json:"status"`
	MasterName  string `json:"masterName"`  // 剥离指针，只传名称，防止死循环
	Addr        string `json:"addr"`        // 接口转字符串
	TunAddr     string `json:"tunAddr"`     // IP 转字符串
	ConnectTime string `json:"connectTime"` // 格式化为人类可读的时间
	ActiveTime  string `json:"activeTime"`  // 转换为字符串 (如 "2h15m")
	ForwardNum  int    `json:"forwardNum"`  // 不传整个 map，只传有几个转发任务，防止数据过于臃肿
}

// ToDTO 将底层的 Info 实体安全地转换为可传输的 DTO 对象
func (info *Info) ToDTO() *core_grpc.InfoDTO {
	info.mu.Lock()
	defer info.mu.Unlock()

	// 1. 安全提取 Master 名称
	masterName := "None"
	if info.master != nil {
		masterName = info.master.Name
	}

	// 2. 安全提取并转换地址
	addrStr := "Unknown"
	if info.Addr != nil {
		addrStr = info.Addr.String()
	}

	tunAddrStr := ""
	if info.tunAddr != nil {
		tunAddrStr = info.tunAddr.String()
	}

	// 3. 返回纯净的结构体
	return &core_grpc.InfoDTO{
		Name:        info.Name,
		Status:      info.Status,
		MasterName:  masterName,
		Addr:        addrStr,
		TunAddr:     tunAddrStr,
		ConnectTime: info.connectTime.Format("2006-01-02 15:04:05"),
		ActiveTime:  info.activeTime.String(),
		ForwardNum:  int32(len(info.Forwards)),
	}
}

// ForwardDTO 是专门用于跨端传输的转发规则结构体
type ForwardDTO struct {
	Name       string `json:"name"`
	Notice     string `json:"notice"`
	Master     bool   `json:"master"`
	TargetName string `json:"targetName"`
	LAddr      string `json:"lAddr"` // 本地监听地址
	RAddr      string `json:"rAddr"` // 远程目标地址
	Proto      string `json:"proto"` // 协议类型 (tcp/udp)
}

// ToDTO 将包含底层网络监听器的 Forward 实体转换为安全的传输对象
func (f *Forward) ToDTO() *core_grpc.ForwardDTO {
	// 防御性提取绑定的节点名称
	targetName := "Unknown"
	if f.Target != nil {
		targetName = f.Target.Name
	}

	return &core_grpc.ForwardDTO{
		Name:       f.Name,
		Master:     f.Master,
		TargetName: targetName,
		LAddr:      f.Info.LAddr,
		RAddr:      f.Info.RAddr,
		Proto:      f.Info.Proto,
	}
}
