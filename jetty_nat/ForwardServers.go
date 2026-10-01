/*
   Copyright (C) 2026  X140J

   This program is free software: you can redistribute it and/or modify
   it under the terms of the GNU Affero General Public License as published by
   the Free Software Foundation, either version 3 of the License, or
   (at your option) any later version.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU Affero General Public License for more details.

   You should have received a copy of the GNU Affero General Public License
   along with this program.  If not, see <https://www.gnu.org/licenses/>.
*/

package JettyNat

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"sort"
	"sync"

	"core/core_grpc"
	"core/logger"
)

type ForwardServer struct {
	Name   string `json:"name"`
	Notice string `json:"notice"`
	LAddr  string `json:"lAddr"`
	Proto  string `json:"proto"`
}

func (f ForwardServer) DTO() *core_grpc.ForwardServerDTO {
	return &core_grpc.ForwardServerDTO{
		Name:   f.Name,
		LAddr:  f.LAddr,
		Proto:  f.Proto,
		Notice: f.Notice,
	}
}

const MaxForward = 200

func forwardServersMsg(msg Msg) Msg {
	var req Msg
	req.Type = Response
	req.ChID = msg.ChID

	forwards := NatInfoMgr.GetMyForwardServers()

	marshal, err := json.Marshal(forwards)
	if err != nil {
		req.Success = false
		req.Data = nil
		req.Message = err.Error()
		return req
	}
	req.Data = marshal
	req.Success = true

	return req
}

func (m *NatInfoManager) GetAllOnForWardServers() []*Forward {
	var All []*Forward

	infos := m.GetAllConnections()
	for _, info := range infos {
		// 必须在 info.mu 保护下复制：直接在 map 上迭代会触发
		// fatal error: concurrent map iteration and map write
		All = append(All, info.snapshotForwards()...)
	}

	sort.Slice(All, func(i, j int) bool {
		return All[i].Name < All[j].Name
	})

	return All
}

func (m *NatInfoManager) SetNewForward(IP string, Proto string, notice string, Ports ...string) error {
	if IP == "" {
		return fmt.Errorf("地址不应为空")
	}
	if Proto != "tcp" && Proto != "udp" {
		return fmt.Errorf("协议应为tcp/udp")
	}
	if len(Ports) == 0 {
		return fmt.Errorf("未指定端口")
	}

	pendingServers := make([]*ForwardServer, 0, len(Ports))
	portSet := make(map[string]bool)

	for _, port := range Ports {
		if portSet[port] {
			continue
		}
		portSet[port] = true

		laddr := net.JoinHostPort(IP, port)
		if !IsValidIPPort(laddr) {
			return fmt.Errorf("地址不合法: %s", laddr)
		}

		cfg := NatInfoMgr.GetConfig()
		name := fmt.Sprintf("%s|%s|%s", cfg.Common.Name, laddr, Proto)

		pendingServers = append(pendingServers, &ForwardServer{
			Name:   name,
			Notice: notice,
			LAddr:  laddr,
			Proto:  Proto,
		})
	}

	if len(pendingServers) == 0 {
		return fmt.Errorf("有效端口为空")
	}

	m.mu.Lock()
	if m.ForwardServer == nil {
		m.ForwardServer = make(map[string]*ForwardServer)
	}

	if len(m.ForwardServer)+len(pendingServers) > MaxForward {
		m.mu.Unlock()
		return fmt.Errorf("系统保护：最多仅支持 %d 个并发端口转发，已达上限 (当前: %d, 欲增加: %d)", MaxForward, len(m.ForwardServer), len(pendingServers))
	}

	for _, f := range pendingServers {
		if _, ok := m.ForwardServer[f.Name]; ok {
			m.mu.Unlock()
			return fmt.Errorf("已存在相同转发服务: %s", f.LAddr)
		}
	}

	for _, f := range pendingServers {
		m.ForwardServer[f.Name] = f
	}
	m.mu.Unlock()

	return m.storeForwardServer()
}

// storeForwardServer 每次配置变动时，将当前最新的转发规则全量覆写到本地
func (m *NatInfoManager) storeForwardServer() error {
	m.mu.Lock()
	data, err := json.MarshalIndent(m.ForwardServer, "", "  ")
	m.mu.Unlock()
	if err != nil {
		return err
	}
	cfg := m.GetConfig()
	return os.WriteFile(cfg.Forward.ForwardPath, data, 0644)
}

func (m *NatInfoManager) GetMyForwardServers() []*ForwardServer {
	m.mu.Lock()
	ForwardServers := make([]*ForwardServer, 0, len(m.ForwardServer))
	for _, v := range m.ForwardServer {
		ForwardServers = append(ForwardServers, v)
	}
	m.mu.Unlock()

	sort.Slice(ForwardServers, func(i, j int) bool {
		return ForwardServers[i].LAddr < ForwardServers[j].LAddr
	})

	return ForwardServers
}

// startForwardByName Abroad
func (info *Info) startForwardByName(name string, RAddr string) error {
	fwp, ok := NatInfoMgr.GetForwardServerByName(name)
	if !ok {
		return fmt.Errorf("未找到转发服务")
	}
	fw := Forward{
		Target: nil,
		Name:   fwp.Name,
		Info: ForwardInfo{
			LAddr: fwp.LAddr,
			RAddr: RAddr,
			Proto: fwp.Proto,
		},
	}
	err := info.OpenForward(&fw)
	if err != nil {
		return err
	}
	return nil
}

func (info *Info) startForwardByAddrProto(LAddr string, Proto string, RAddr string) (err error) {
	f, ok := NatInfoMgr.GetForwardServerByLAddrProto(LAddr, Proto)
	if !ok {
		err = errors.New("Can't find ForwardServer ")
		return err
	}
	var fw = Forward{
		Name: f.Name,
		Info: ForwardInfo{
			Proto: f.Proto,
			LAddr: f.LAddr,
			RAddr: RAddr,
		},
	}
	err = info.OpenForward(&fw)
	if err != nil {
		return err
	}
	return err
}

func (m *NatInfoManager) GetForwardServerByLAddrProto(LAddr string, Proto string) (f *ForwardServer, ok bool) {
	cfg := m.GetConfig()
	name := fmt.Sprintf("%s|%s|%s", cfg.Common.Name, LAddr, Proto)
	return m.GetForwardServerByName(name)
}

// GetForwardServerByName 并发安全地按名称获取转发服务配置
func (m *NatInfoManager) GetForwardServerByName(name string) (*ForwardServer, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	f, ok := m.ForwardServer[name]
	return f, ok
}

func (m *NatInfoManager) DeleteForwardServerByIPProtoPorts(IP string, Proto string, ports ...string) error {
	if IP == "" {
		return fmt.Errorf("地址不应为空")
	}
	if Proto != "tcp" && Proto != "udp" {
		return fmt.Errorf("协议应为tcp/udp")
	}
	if len(ports) == 0 {
		return fmt.Errorf("未指定端口")
	}

	namesToDelete := make([]string, 0, len(ports))
	portSet := make(map[string]bool)

	cfg := m.GetConfig()
	for _, port := range ports {
		if portSet[port] {
			continue
		}
		portSet[port] = true
		laddr := net.JoinHostPort(IP, port)
		name := fmt.Sprintf("%s|%s|%s", cfg.Common.Name, laddr, Proto)
		namesToDelete = append(namesToDelete, name)
	}

	if len(namesToDelete) == 0 {
		return fmt.Errorf("有效端口为空")
	}

	m.mu.Lock()
	if m.ForwardServer != nil {
		for _, name := range namesToDelete {
			delete(m.ForwardServer, name)
		}
	}
	m.mu.Unlock()

	return m.storeForwardServer()
}

func (m *NatInfoManager) DeleteForwardServerByName(name ...string) error {

	namesToDelete := make([]string, 0, len(name))
	portSet := make(map[string]bool)

	for k, v := range name {
		if portSet[v] {
			continue
		}
		portSet[v] = true
		namesToDelete = append(namesToDelete, name[k])
	}

	if len(namesToDelete) == 0 {
		return fmt.Errorf("有效端口为空")
	}

	m.mu.Lock()
	if m.ForwardServer != nil {
		for _, v := range namesToDelete {
			delete(m.ForwardServer, v)
		}
	}
	m.mu.Unlock()

	return m.storeForwardServer()
}

func (info *Info) GetForwardServers() ([]*ForwardServer, error) {
	req, err := info.grpcClient.GetForwardServers(nil, nil)
	if err != nil {
		return nil, err
	}
	var ForwardServers []*ForwardServer
	for _, v := range req.List {
		ForwardServers = append(ForwardServers, &ForwardServer{Name: v.Name, Notice: v.Notice, LAddr: v.LAddr, Proto: v.Proto})
	}
	return ForwardServers, nil
}

func (info *Info) AutoStartForwards() error {
	fs, err := info.GetForwardServers()
	if err != nil {
		return err
	}

	if len(fs) == 0 {
		return nil
	}

	ip := info.tunAddr.String()
	var batchList []BatchForwardItem

	for _, v := range fs {
		_, port, err := net.SplitHostPort(v.LAddr)
		if err != nil {
			logger.Sugar.Errorf("解析转发规则 [%s] 失败: %v", v.Name, err)
			continue
		}

		batchList = append(batchList, BatchForwardItem{
			Name: v.Name,
			Addr: fmt.Sprintf("%s:%s", ip, port),
		})
	}

	if len(batchList) == 0 {
		return nil
	}

	if len(batchList) > MaxForward {
		logger.Sugar.Warnf("系统保护：尝试自动启动 %d 个端口，已安全截断至 %d 个", len(batchList), MaxForward)
		batchList = batchList[:MaxForward] // 直接切片，丢弃多余的
	}

	// 2. 将整个切片打包成 JSON
	batchData, err := json.Marshal(batchList)
	if err != nil {
		return fmt.Errorf("批量打包失败: %v", err)
	}

	// 3. 🌟 只发送一次网络请求！
	req := Msg{
		Type:    BatchForwardName,
		Message: string(batchData), // 放在 Message 字段里带过去
	}

	_, err = info.ControlStreamRequest(req)
	if err != nil {
		return fmt.Errorf("批量发送启动请求失败: %v", err)
	}

	logger.Sugar.Infof("成功向对端发送了 %d 条端口转发任务", len(batchList))
	return nil
}

// BatchForwardItem 批量转发的单条项
type BatchForwardItem struct {
	Name string `json:"name"`
	Addr string `json:"addr"`
}

func JettBatchForwardByNameHandler(info *Info, msg Msg) error {
	var batchList []BatchForwardItem
	if err := json.Unmarshal([]byte(msg.Message), &batchList); err != nil {
		return fmt.Errorf("解析批量数据失败: %v", err)
	}

	if len(batchList) > 1000 {
		return fmt.Errorf("安全拒绝：对端请求启动 %d 个端口，超过系统硬限制 %d 个", len(batchList), MaxForward)
	}

	go func() {
		var forwards []*Forward
		// 1. 在纯内存中组装需要开启的 Forward 对象，速度极快（纳秒级）
		for _, item := range batchList {
			fwp, ok := NatInfoMgr.GetForwardServerByName(item.Name)
			if !ok {
				continue
			}

			fw := &Forward{
				Name: fwp.Name,
				Info: ForwardInfo{ // 请对照你项目中的实际结构名调整
					LAddr: fwp.LAddr,
					RAddr: item.Addr,
					Proto: fwp.Proto,
				},
			}
			forwards = append(forwards, fw)
		}

		// 🌟 2. 调用我们刚写的批量开启方法（只会引发 1 次网络发送）
		err := info.BatchOpenForward(forwards)
		if err != nil {
			logger.Sugar.Errorf("批量协商隧道失败: %v", err)
		} else {
			logger.Sugar.Infof("[INFO] %d 条批量转发任务已在本地全部启动完毕！", len(forwards))
			SendNewForwardCh(nil)
		}
	}()

	return nil
}

func (info *Info) BatchOpenForward(forwards []*Forward) error {
	// 1. 将几万条协商请求打包进一个大包裹
	msg := Msg{
		ChID:    0,
		Type:    BatchForwardTYPE,
		Success: true,
		Message: "batch forward request",
	}

	for _, fw := range forwards {
		fw.Master = true
	}
	payload, _ := json.Marshal(forwards)
	msg.Data = payload

	err := info.ControlStreamSendMsg(msg)
	if err != nil {
		return err
	}

	limitCh := make(chan struct{}, 100) // 保护本地 OS 文件句柄
	var wg sync.WaitGroup

	for _, fw := range forwards {
		wg.Add(1)
		go func(f *Forward) {
			defer wg.Done()
			limitCh <- struct{}{}
			defer func() { <-limitCh }()

			f.Master = false
			err := info.StartForward(f)
			if err != nil {
				logger.Sugar.Errorf("本地启动隧道 [%s] 失败: %v", f.Name, err)
			}
		}(fw)
	}

	wg.Wait()
	return nil
}

func (info *Info) StopOnForwardServerByName(name string) error {
	f, ok := info.GetForward(name)
	if !ok {
		return errors.New("未找到目标转发服务")
	}
	f.Stop()
	return nil
}
