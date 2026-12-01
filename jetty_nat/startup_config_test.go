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
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"core/auth"
)

func TestMissingConfigDoesNotCreateFiles(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing", "core.ini")
	_, err := LoadConfig(path)
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected missing configuration error, got %v", err)
	}
	if _, err := os.Stat(filepath.Dir(path)); !os.IsNotExist(err) {
		t.Fatal("loading configuration created a directory")
	}
}

func startupConfigText(t *testing.T) string {
	t.Helper()
	pub, priv, err := auth.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	return "[KeyConfig]\nPublicKey = " + pub + "\nPrivateKey = " + priv + "\nPassKey = local-test-key\n" +
		"[CommonConfig]\nname = node-a\nlistenPort = 5502\nCoreGRPCAddr = 127.0.0.1:9000\nWhiteListMode = false\n" +
		"[LighthouseConfig]\nAutoConnect = false\n[ForwardConfig]\nOn = false\n[TunConfig]\nOn = false\n"
}

func TestStartupConfigValidationDoesNotRewriteInput(t *testing.T) {
	valid := startupConfigText(t)
	_, otherPrivate, err := auth.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct{ name, text, field string }{
		{"missing-name", strings.Replace(valid, "name = node-a", "name = null", 1), "CommonConfig.name"},
		{"invalid-port", strings.Replace(valid, "listenPort = 5502", "listenPort = 0", 1), "CommonConfig.listenPort"},
		{"remote-ipc", strings.Replace(valid, "127.0.0.1:9000", "0.0.0.0:9000", 1), "CommonConfig.CoreGRPCAddr"},

		{"invalid-private", strings.Replace(valid, "PrivateKey = ", "PrivateKey = secret-invalid-", 1), "KeyConfig.PrivateKey"},
		{"invalid-bool", strings.Replace(valid, "WhiteListMode = false", "WhiteListMode = banana", 1), "解析"},
		{"mismatched-key", replacePrivateKey(valid, otherPrivate), "KeyConfig.PrivateKey"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Chdir(dir)
			path := filepath.Join(dir, "core.ini")
			if err := os.WriteFile(path, []byte(tc.text), 0600); err != nil {
				t.Fatal(err)
			}
			_, err := LoadConfig(path)
			if err == nil || !strings.Contains(err.Error(), tc.field) {
				t.Fatalf("expected field %s, got %v", tc.field, err)
			}
			if strings.Contains(err.Error(), "secret-invalid-") || strings.Contains(err.Error(), otherPrivate) {
				t.Fatal("error disclosed private key")
			}
			got, readErr := os.ReadFile(path)
			if readErr != nil || string(got) != tc.text {
				t.Fatal("startup changed the configuration")
			}
			if _, err := os.Stat("config"); !os.IsNotExist(err) {
				t.Fatal("startup created sidecar configuration")
			}
		})
	}
}

func replacePrivateKey(text, private string) string {
	lines := strings.Split(text, "\n")
	for i, line := range lines {
		if strings.HasPrefix(line, "PrivateKey = ") {
			lines[i] = "PrivateKey = " + private
		}
	}
	return strings.Join(lines, "\n")
}

func TestValidConfigLoadsWithoutSideEffects(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	path := filepath.Join(dir, "core.ini")
	text := startupConfigText(t)
	if err := os.WriteFile(path, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Common.Name != "node-a" {
		t.Fatal("configuration was not loaded")
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatal("read-only loading created files")
	}
}

func TestLoadConfigGeneratesMissingCredentials(t *testing.T) {
	for _, missing := range []string{"PublicKey", "PrivateKey", "PassKey", "all"} {
		t.Run(missing, func(t *testing.T) {
			t.Chdir(t.TempDir())
			if err := os.Mkdir("config", 0700); err != nil {
				t.Fatal(err)
			}
			valid := startupConfigText(t)
			if err := os.WriteFile(ConfigPath, []byte(valid), 0600); err != nil {
				t.Fatal(err)
			}
			original, err := LoadConfig(ConfigPath)
			if err != nil {
				t.Fatal(err)
			}
			text := valid
			for _, key := range []string{"PublicKey", "PrivateKey", "PassKey"} {
				if missing == key || missing == "all" {
					text = strings.Replace(text, key+" = ", "Ignored"+key+" = ", 1)
				}
			}
			if err := os.WriteFile(ConfigPath, []byte(text), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadConfig(ConfigPath)
			if err != nil {
				t.Fatal(err)
			}
			if err := cfg.Validate(); err != nil {
				t.Fatalf("generated credentials are invalid: %v", err)
			}
			if missing == "PassKey" {
				if cfg.Key.PublicKey != original.Key.PublicKey || cfg.Key.PrivateKey != original.Key.PrivateKey {
					t.Fatal("generating a passkey replaced the existing identity")
				}
			} else if missing != "all" && cfg.Key.PassKey != original.Key.PassKey {
				t.Fatal("generating an identity replaced the existing passkey")
			}
			persisted, err := os.ReadFile(ConfigPath)
			if err != nil || string(persisted) == text {
				t.Fatal("generated credentials were not saved")
			}
			reloaded, err := LoadConfig(ConfigPath)
			if err != nil {
				t.Fatal(err)
			}
			if reloaded.Key != cfg.Key {
				t.Fatal("saved credentials changed after reload")
			}
			after, err := os.ReadFile(ConfigPath)
			if err != nil || string(after) != string(persisted) {
				t.Fatal("reloading complete credentials rewrote the configuration")
			}
			if cfg.Common != original.Common {
				t.Fatal("credential generation changed common configuration")
			}
		})
	}
}

func TestOptionalConfigLoadersDoNotCreateTemplates(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing", "whitelist")
	_, _ = LoadWhitelist(path)
	_ = LoadAutoConnKeys(filepath.Join(filepath.Dir(path), "autoconn"))
	if _, err := os.Stat(filepath.Dir(path)); !os.IsNotExist(err) {
		t.Fatal("optional loading generated templates")
	}
}
