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
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const WhiteListPath = "./config/whitelist"

const whitelistTemplate = `# Jetty 白名单
# 格式: pubkey = noteName
# 使用 公钥 作为凭证
# 以 # 开头的行为注释，空行忽略
#
# 示例:
# a1b2c3d4e5f6... = 家里的笔记本
# f7e8d9c0b1a2...
`

// LoadWhitelist 从 whitelist 文件读取白名单
// 读取失败直接返回错误；启动时不创建模板。
func LoadWhitelist(filePath string) (map[string]string, error) {
	result := make(map[string]string)

	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, err
	}

	lines := strings.Split(string(data), "\n")
	for i, raw := range lines {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		var key, value string
		if idx := strings.Index(line, "="); idx >= 0 {
			key = strings.TrimSpace(line[:idx])
			value = strings.TrimSpace(line[idx+1:])
		} else {
			// 兼容空白分隔
			fields := strings.Fields(line)
			if len(fields) < 2 {
				return nil, fmt.Errorf("白名单第 %d 行格式无效", i+1)
			}
			key = fields[0]
			value = strings.Join(fields[1:], " ")
		}

		if !isAutoConnPubKey(key) {
			return nil, fmt.Errorf("白名单第 %d 行公钥格式无效", i+1)
		}
		result[key] = value
	}

	return result, nil
}

// SaveWhitelist 将白名单写入文件（排序、原子写）
func SaveWhitelist(filePath string, whitelist map[string]string) error {
	dir := filepath.Dir(filePath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}

	keys := make([]string, 0, len(whitelist))
	for k := range whitelist {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var buf strings.Builder
	buf.WriteString(whitelistTemplate + "\n\n")
	for _, k := range keys {
		buf.WriteString(k)
		buf.WriteString(" = ")
		buf.WriteString(whitelist[k])
		buf.WriteString("\n")
	}

	// 原子写：先写临时文件再 rename，避免写一半进程被杀导致文件损坏
	tmpPath := filePath + ".tmp"
	if err := os.WriteFile(tmpPath, []byte(buf.String()), 0644); err != nil {
		return err
	}
	return os.Rename(tmpPath, filePath)
}
