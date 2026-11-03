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
	_, err := LoadOrCreateConfig(path)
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
		{"missing-key", strings.Replace(valid, "PublicKey = ", "IgnoredPublicKey = ", 1), "KeyConfig.PublicKey"},
		{"missing-passkey", strings.Replace(valid, "PassKey = local-test-key", "PassKey =", 1), "KeyConfig.PassKey"},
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
			_, err := LoadOrCreateConfig(path)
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
	cfg, err := LoadOrCreateConfig(path)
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

func TestOptionalConfigLoadersDoNotCreateTemplates(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing", "whitelist")
	_, _ = LoadWhitelist(path)
	_ = LoadAutoConnKeys(filepath.Join(filepath.Dir(path), "autoconn"))
	if _, err := os.Stat(filepath.Dir(path)); !os.IsNotExist(err) {
		t.Fatal("optional loading generated templates")
	}
}
