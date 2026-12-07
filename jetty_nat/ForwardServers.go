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
	"core/core_grpc"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"sort"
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
	if m.forwardServer == nil {
		m.forwardServer = make(map[string]*ForwardServer)
	}

	if len(m.forwardServer)+len(pendingServers) > MaxForward {
		m.mu.Unlock()
		return fmt.Errorf("系统保护：最多仅支持 %d 个并发端口转发，已达上限 (当前: %d, 欲增加: %d)", MaxForward, len(m.forwardServer), len(pendingServers))
	}

	for _, f := range pendingServers {
		if _, ok := m.forwardServer[f.Name]; ok {
			m.mu.Unlock()
			return fmt.Errorf("已存在相同转发服务: %s", f.LAddr)
		}
	}

	for _, f := range pendingServers {
		m.forwardServer[f.Name] = f
	}
	m.mu.Unlock()

	return m.storeForwardServer()
}

// storeForwardServer 每次配置变动时，将当前最新的转发规则全量覆写到本地
func (m *NatInfoManager) storeForwardServer() error {
	m.mu.Lock()
	data, err := json.MarshalIndent(m.forwardServer, "", "  ")
	m.mu.Unlock()
	if err != nil {
		return err
	}
	cfg := m.GetConfig()
	return os.WriteFile(cfg.Forward.ForwardPath, data, 0644)
}

func (m *NatInfoManager) GetMyForwardServers() []*ForwardServer {
	m.mu.Lock()
	ForwardServers := make([]*ForwardServer, 0, len(m.forwardServer))
	for _, v := range m.forwardServer {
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
	fw := &Forward{
		Target: nil,
		Name:   fwp.Name,
		Info: ForwardInfo{
			LAddr: fwp.LAddr,
			RAddr: RAddr,
			Proto: fwp.Proto,
		},
	}
	_, err := info.StartForward(fw)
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
	_, err = info.StartForward(&fw)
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
	f, ok := m.forwardServer[name]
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
	if m.forwardServer != nil {
		for _, name := range namesToDelete {
			delete(m.forwardServer, name)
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
	if m.forwardServer != nil {
		for _, v := range namesToDelete {
			delete(m.forwardServer, v)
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

func (info *Info) StopOnForwardServerByName(name string) error {
	f, ok := info.GetForward(name)
	if !ok {
		return errors.New("未找到目标转发服务")
	}
	return info.StopForwardByID(f.UUID)
}
