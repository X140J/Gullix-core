//go:build windows

package tun

import (
	"bufio"
	"core/logger"
	"fmt"
	"os"
	"strings"
)

const hostsFilePath = `C:\Windows\System32\drivers\etc\hosts`
const gullixMarker = "#Gullix"

// AddHost 动态添加一条本地域名解析
func AddHost(ip string, hostname string) error {
	hostname = strings.ToLower(hostname)
	content, err := os.ReadFile(hostsFilePath)
	if err == nil {
		if strings.Contains(string(content), fmt.Sprintf("%s %s %s", ip, hostname, gullixMarker)) {
			return nil // 已经存在，直接返回
		}
	}
	file, err := os.OpenFile(hostsFilePath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("打开 hosts 文件失败 (请确认是否有管理员权限): %v", err)
	}
	defer file.Close()
	entry := fmt.Sprintf("\n%s %s %s\n", ip, hostname, gullixMarker)
	if _, err := file.WriteString(entry); err != nil {
		return fmt.Errorf("写入 hosts 失败: %v", err)
	}

	logger.Sugar.Infof("[INFO] 已添加 DNS 解析: %s -> %s", hostname, ip)
	return nil
}

// RemoveHost 动态移除指定的域名解析
func RemoveHost(hostname string) error {
	hostname = strings.ToLower(hostname)
	file, err := os.Open(hostsFilePath)
	if err != nil {
		return err
	}

	var newLines []string
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.Contains(line, hostname) && strings.Contains(line, gullixMarker) {
			logger.Sugar.Infof("[INFO] 已移除 DNS 解析: %s", hostname)
			continue
		}
		newLines = append(newLines, line)
	}
	file.Close()

	if err := scanner.Err(); err != nil {
		return err
	}
	output := strings.Join(newLines, "\n")
	err = os.WriteFile(hostsFilePath, []byte(output), 0644)
	if err != nil {
		return fmt.Errorf("覆盖 hosts 文件失败: %v", err)
	}

	return nil
}
