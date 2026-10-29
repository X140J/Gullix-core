package JettyNat

import (
	"os"
	"path/filepath"
	"sort"
	"strings"

	"core/logger"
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
// 文件不存在时会创建带注释头的模板文件，并返回空 map，不报错
func LoadWhitelist(filePath string) (map[string]string, error) {
	result := make(map[string]string)

	data, err := os.ReadFile(filePath)
	if err != nil {
		if os.IsNotExist(err) {
			// 首次运行：初始化模板文件
			if initErr := initWhitelistFile(filePath); initErr != nil {
				logger.Sugar.Warnf("初始化 whitelist 文件失败 (%s): %v", filePath, initErr)
			} else {
				logger.Sugar.Infof("whitelist 文件不存在，已创建模板: %s", filePath)
			}
			return result, nil
		}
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
				logger.Sugar.Warnf("白名单第 %d 行格式无效，已忽略: %q", i+1, line)
				continue
			}
			key = fields[0]
			value = strings.Join(fields[1:], " ")
		}

		if key == "" {
			logger.Sugar.Warnf("白名单第 %d 行缺少 pubkey，已忽略: %q", i+1, line)
			continue
		}
		if _, dup := result[key]; dup {
			logger.Sugar.Warnf("白名单第 %d 行 pubkey 重复，后者覆盖前者: %s", i+1, key)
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
	buf.WriteString("# Jetty 白名单\n")
	buf.WriteString("# 格式: pubkey = noteName\n")
	buf.WriteString("# 以 # 开头的行为注释，空行忽略\n\n")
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

// initWhitelistFile 创建目录并写入模板文件（原子写）
func initWhitelistFile(filePath string) error {
	dir := filepath.Dir(filePath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}

	tmpPath := filePath + ".tmp"
	if err := os.WriteFile(tmpPath, []byte(whitelistTemplate), 0644); err != nil {
		return err
	}
	return os.Rename(tmpPath, filePath)
}
