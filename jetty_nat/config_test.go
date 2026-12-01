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
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// 用白名单模式启动时，独立 whitelist 文件中的条目必须被正确加载并放行，
// 不能 panic，也不能把所有人拒之门外。
func TestLoadConfigPopulatesWhitelist(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	path := filepath.Join(dir, "core.ini")

	content := strings.Replace(startupConfigText(t), "WhiteListMode = false", "WhiteListMode = true", 1)
	key := strings.Repeat("ab", 32)
	if err := os.Mkdir("config", 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(WhiteListPath, []byte(key+" = alice\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("写入临时配置失败: %v", err)
	}

	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig 返回错误: %v", err)
	}

	if !cfg.Common.WhiteListMode {
		t.Fatal("WhiteListMode 未被正确加载")
	}
	if cfg.Whitelist == nil {
		t.Fatal("Whitelist 为 nil：白名单模式会拒绝所有节点")
	}
	if _, ok := cfg.Whitelist[key]; !ok {
		t.Fatalf("白名单条目丢失: %#v", cfg.Whitelist)
	}
	if !cfg.IsKeyAllowed(key) {
		t.Fatal("IsKeyAllowed 应放行白名单内的公钥")
	}
	if cfg.IsKeyAllowed("not-in-list") {
		t.Fatal("IsKeyAllowed 不应放行不在白名单内的公钥")
	}
}

// 同一个配置文件重复加载必须得到相同结果（幂等），且不 panic。
func TestLoadConfigIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	path := filepath.Join(dir, "core.ini")
	if err := os.WriteFile(path, []byte(startupConfigText(t)), 0600); err != nil {
		t.Fatal(err)
	}

	if _, err := LoadConfig(path); err != nil {
		t.Fatalf("首次加载配置失败: %v", err)
	}
	second, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("二次加载配置失败: %v", err)
	}
	if second.Common.ListenPort != "5502" {
		t.Fatalf("默认端口错误: %q", second.Common.ListenPort)
	}
}
