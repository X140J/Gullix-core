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
	"bufio"
	"core/jetty_grpc"
	"core/logger"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const Historypath = "./tmp/"

// NatHistory 用于映射到数据库表或序列化为 JSON 的结构体
type NatHistory struct {
	RecordID      uint      `gorm:"primaryKey"`  // 数据库的主键（如果是 SQL）
	StructType    string    `json:"struct_type"` // 结构体名称，例如 "JettyNatInfo"
	NodeID        string    `json:"node_id"`     // 对应 info.ID
	Status        string    `json:"status"`
	Mod           int       `json:"mod"`
	Address       string    `json:"address"`
	PublicKey     string    `json:"public_key"`
	MasterID      string    `json:"master_id"`
	MasterAddress string    `json:"master_address"`
	ConnectTime   time.Time `json:"connect_time"`
	ActiveSeconds float64   `json:"active_seconds"`
	RecordTime    time.Time `json:"record_time"`
}

var fileMu sync.Mutex

// ExtractToHistory 负责将运行时状态转换为存储状态
func ExtractToHistory(info *Info) NatHistory {
	// 加锁以确保读取时的并发安全（因为原始结构体里有 sync.Mutex）
	info.mu.Lock()
	defer info.mu.Unlock()

	history := NatHistory{
		StructType:    "JettyNatInfo", // 记录结构体的名称
		NodeID:        info.Name,
		Status:        info.Status.String(),
		Mod:           info.Mod,
		ConnectTime:   info.connectTime,
		PublicKey:     info.PublicKey,
		ActiveSeconds: info.activeTime.Seconds(), // 转换为易于数据库存储的 float64
		RecordTime:    time.Now(),                // 当前打点记录的时间
	}

	// 1. 处理自身的地址 (net.Addr 是接口，需要防空并转为字符串)
	if info.Addr != nil {
		history.Address = info.Addr.String()
	}

	// 2. 处理 Master 的 ID 和地址 (嵌套指针提取)
	if info.master != nil {
		history.MasterID = info.master.Name
		if info.master.Addr != nil {
			history.MasterAddress = info.master.Addr.String()
		}
	}

	return history
}

// SaveHistoryToTmpJSON 将单条历史记录追加到 /tmp 下的 JSONL 文件中
func (history NatHistory) SaveHistoryToTmpJSON() error {
	jsonData, err := json.Marshal(history)
	if err != nil {
		return fmt.Errorf("JSON 序列化失败: %v", err)
	}

	jsonData = append(jsonData, '\n')

	filePath := filepath.Join(Historypath + "jetty_nat_history.jsonl")
	dirPath := filepath.Dir(filePath)
	if err = os.MkdirAll(dirPath, 0755); err != nil {
		return fmt.Errorf("自动创建目录失败: %v", err)
	}

	fileMu.Lock()
	defer fileMu.Unlock()

	file, err := os.OpenFile(filePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return fmt.Errorf("打开/创建历史记录文件失败: %v", err)
	}
	defer func(file *os.File) {
		err := file.Close()
		if err != nil {
			logger.Sugar.Warnf("文件关闭错误: %s", err)
		}
	}(file)

	if _, err := file.Write(jsonData); err != nil {
		return fmt.Errorf("写入历史记录失败: %v", err)
	}

	return nil
}

// ReadHistoryConnectionFromJSONL 逐行读取并解析 JSONL 文件
func ReadHistoryConnectionFromJSONL(filePath string) ([]NatHistory, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("无法打开文件: %v", err)
	}

	defer func(file *os.File) {
		err := file.Close()
		if err != nil {
			logger.Sugar.Warnf("文件关闭错误: %s", err)
		}
	}(file)

	var histories []NatHistory
	scanner := bufio.NewScanner(file)
	// 默认单行上限仅 64KB，超长行会静默截断后续内容，这里放宽到 1MB
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	lineNum := 0
	for scanner.Scan() {
		lineNum++
		lineData := scanner.Bytes()
		if len(lineData) == 0 {
			continue
		}
		var record NatHistory
		err := json.Unmarshal(lineData, &record)
		if err != nil {
			fmt.Printf("警告: 无法解析第 %d 行的数据: %v\n", lineNum, err)
			continue
		}
		histories = append(histories, record)
	}
	if err := scanner.Err(); err != nil {
		return histories, fmt.Errorf("读取文件时发生错误: %v", err)
	}

	return histories, nil
}

// ClearHistoryConnectionJSONL 清空 JSONL 历史记录文件
func ClearHistoryConnectionJSONL(filePath string) error {
	err := os.WriteFile(filePath, []byte{}, 0600)
	if err != nil {
		return fmt.Errorf("清空历史记录失败: %v", err)
	}
	return nil
}

type PubKeyConnectHistory struct {
	UUID       []byte    `json:"UUID"`
	FromPubKey string    `json:"FromPubKey"`
	ToPubkey   string    `json:"ToPubkey"`
	Time       string    `json:"Time"`
	RecordTime time.Time `json:"record_time"`
}

func ExtractToPubKeyHistory(data *jetty_grpc.JettyPubConnectRequest) (*PubKeyConnectHistory, bool) {
	if data == nil {
		return nil, false
	}

	history := PubKeyConnectHistory{
		UUID:       data.UUID,
		FromPubKey: data.FormPubkey,
		ToPubkey:   data.ToPubKey,
		Time:       data.Time,
		RecordTime: time.Now(),
	}

	return &history, true
}

func (history PubKeyConnectHistory) SaveHistoryToTmpJSON() error {
	jsonData, err := json.Marshal(history)
	if err != nil {
		return fmt.Errorf("JSON 序列化失败: %v", err)
	}

	jsonData = append(jsonData, '\n')

	filePath := filepath.Join(Historypath + "pubkey_connect_history.jsonl")
	dirPath := filepath.Dir(filePath)
	if err = os.MkdirAll(dirPath, 0755); err != nil {
		return fmt.Errorf("自动创建目录失败: %v", err)
	}

	fileMu.Lock()
	defer fileMu.Unlock()

	file, err := os.OpenFile(filePath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return fmt.Errorf("打开/创建历史记录文件失败: %v", err)
	}
	defer func(file *os.File) {
		err := file.Close()
		if err != nil {
			logger.Sugar.Warnf("文件关闭错误: %s", err)
		}
	}(file)

	if _, err := file.Write(jsonData); err != nil {
		return fmt.Errorf("写入历史记录失败: %v", err)
	}

	return nil
}
