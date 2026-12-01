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

package main

import (
	JettyNat "core/jetty_nat"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestInitializeAndLoad(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := initialize("config", "node-a", "5510"); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"config/core.ini", "config/whitelist"} {
		info, err := os.Stat(path)
		if err != nil || (runtime.GOOS != "windows" && info.Mode().Perm() != 0600) {
			t.Fatalf("%s: %v %v", path, info, err)
		}
	}
	config, err := JettyNat.LoadConfig(JettyNat.ConfigPath)
	if err != nil {
		t.Fatal(err)
	}
	if config.Common.Name != "node-a" || config.Common.ListenPort != "5510" || config.Common.WhiteListMode || config.Tun.On || config.Forward.On {
		t.Fatalf("unexpected initial configuration: %+v", config.Common)
	}
	before, err := os.ReadFile(JettyNat.ConfigPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := initialize("config", "node-b", "5511"); err == nil {
		t.Fatal("reinitialization should not replace an identity")
	}
	after, err := os.ReadFile(JettyNat.ConfigPath)
	if err != nil || string(before) != string(after) {
		t.Fatal("reinitialization changed the existing identity")
	}
}

func TestInitializeInvalidInput(t *testing.T) {
	for _, tc := range []struct{ name, port string }{
		{"", "5502"}, {"null", "5502"}, {" node", "5502"}, {"a|b", "5502"}, {"node", "0"},
		{"node\n[KeyConfig]\nPassKey = attacker", "5502"}, {"node; injected", "5502"},
	} {
		t.Run(tc.name+"-"+tc.port, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config")
			if err := initialize(path, tc.name, tc.port); err == nil {
				t.Fatal("invalid input accepted")
			}
			if _, err := os.Stat(filepath.Join(path, "core.ini")); !os.IsNotExist(err) {
				t.Fatal("invalid input created a configuration")
			}
		})
	}
}

func TestInitializeRejectsSymlinkDirectory(t *testing.T) {
	root := t.TempDir()
	actual := filepath.Join(root, "actual")
	if err := os.Mkdir(actual, 0700); err != nil {
		t.Fatal(err)
	}
	linked := filepath.Join(root, "linked")
	if err := os.Symlink(actual, linked); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := initialize(linked, "node-a", "5502"); err == nil {
		t.Fatal("accepted a symlinked configuration directory")
	}
	if _, err := os.Stat(filepath.Join(actual, "core.ini")); !os.IsNotExist(err) {
		t.Fatal("wrote configuration through a symlink")
	}
}

func TestInitializePreservesExistingWhitelist(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.Mkdir("config", 0700); err != nil {
		t.Fatal(err)
	}
	const whitelist = "# existing allowlist\n"
	if err := os.WriteFile("config/whitelist", []byte(whitelist), 0600); err != nil {
		t.Fatal(err)
	}
	if err := initialize("config", "node-a", "5502"); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile("config/whitelist")
	if err != nil || strings.TrimSpace(string(data)) != strings.TrimSpace(whitelist) {
		t.Fatal("existing whitelist changed")
	}
}
