package JettyNat

import (
	"os"
	"path/filepath"
	"strings"

	"core/logger"
)

const autoConnPath = "./config/autoconn"

const autoConnTemplate = `# Jetty 自动连接列表
# 格式: pubkey = noteName（备注可留空，会被忽略）
# 启动时会对每个公钥发起一次连接探测
# 以 # 开头的行为注释，空行忽略
#
# 示例:
# a1b2c3d4e5f6... = 家里的NAS
# f7e8d9c0b1a2...
`

// LoadAutoConnKeys 从 autoconn 文件读取公钥列表
// 只取每行的第一个字段（或 = 左边的部分），备注/空白均忽略
// 文件不存在时会创建带注释头的模板文件，并返回 nil
// todo:支持进行 ip:addr 的直连方法
func LoadAutoConnKeys(filePath string) []string {
	data, err := os.ReadFile(filePath)
	if err != nil {
		if os.IsNotExist(err) {
			// 首次运行：初始化模板文件
			if initErr := initAutoConnFile(filePath); initErr != nil {
				logger.Sugar.Warnf("初始化 autoconn 文件失败 (%s): %v", filePath, initErr)
			} else {
				logger.Sugar.Infof("autoconn 文件不存在，已创建模板: %s", filePath)
			}
			return nil
		}
		logger.Sugar.Errorf("读取 autoconn 文件失败 (%s): %v", filePath, err)
		return nil
	}

	var keys []string
	seen := make(map[string]struct{})
	for i, raw := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		// 支持 "pubkey = note" 和 "pubkey note" 两种写法，备注直接丢弃
		if idx := strings.Index(line, "="); idx >= 0 {
			line = strings.TrimSpace(line[:idx])
		} else if f := strings.Fields(line); len(f) > 0 {
			line = f[0]
		}

		if line == "" {
			logger.Sugar.Infof("autoconn 第 %d 行无有效 pubkey，已忽略", i+1)
			continue
		}
		if _, dup := seen[line]; dup {
			continue
		}
		seen[line] = struct{}{}
		keys = append(keys, line)
	}
	return keys
}

// initAutoConnFile 创建目录并写入模板文件（原子写）
func initAutoConnFile(filePath string) error {
	dir := filepath.Dir(filePath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}

	// 先写临时文件再 rename，防止写一半进程被杀留下半个文件
	tmpPath := filePath + ".tmp"
	if err := os.WriteFile(tmpPath, []byte(autoConnTemplate), 0644); err != nil {
		return err
	}
	return os.Rename(tmpPath, filePath)
}
