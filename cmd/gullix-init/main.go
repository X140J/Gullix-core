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
	"bytes"
	"core/auth"
	JettyNat "core/jetty_nat"
	"errors"
	"flag"
	"fmt"
	"gopkg.in/ini.v1"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

func main() {
	name := flag.String("name", "", "unique node name")
	port := flag.String("port", "5502", "QUIC UDP port")
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "unexpected positional arguments")
		os.Exit(2)
	}
	if err := initialize("config", *name, *port); err != nil {
		fmt.Fprintln(os.Stderr, "initialization failed:", err)
		os.Exit(1)
	}
	fmt.Println("Created config/core.ini and config/whitelist. Keep the private key and PassKey secret.")
}

func initialize(dir, name, port string) error {
	if strings.TrimSpace(name) == "" || strings.ContainsAny(name, ";#=[]") {
		return errors.New("node name is missing or contains INI syntax")
	}
	if info, err := os.Lstat(dir); err == nil {
		if !info.IsDir() {
			return fmt.Errorf("%s must be a directory, not a symlink or file", dir)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(dir)
		if err != nil {
			return err
		}
		if info.Mode().Perm() != 0700 {
			return fmt.Errorf("%s must have mode 0700 (chmod 700 %s)", dir, dir)
		}
	}
	configPath := filepath.Join(dir, "core.ini")
	if _, err := os.Lstat(configPath); err == nil {
		return fmt.Errorf("%s already exists; refusing to replace the node identity", configPath)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	lockPath := filepath.Join(dir, ".init.lock")
	lock, err := os.OpenFile(lockPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return fmt.Errorf("initialization lock %s: %w", lockPath, err)
	}
	_ = lock.Close()
	defer os.Remove(lockPath)
	if _, err := os.Lstat(configPath); err == nil {
		return fmt.Errorf("%s already exists; refusing to replace the node identity", configPath)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	pub, priv, err := auth.GenerateKeyPair()
	if err != nil {
		return err
	}
	pass, err := auth.GeneratePassKey()
	if err != nil {
		return err
	}
	cfg := &JettyNat.AppConfig{
		FirstTime: true,
		Key:       JettyNat.KeyConfig{PublicKey: pub, PrivateKey: priv, PassKey: pass},
		Common: JettyNat.CommonConfig{
			Name: name, ListenPort: port, CoreGRPCAddr: "127.0.0.1:9000",
		},
		Lighthouse: JettyNat.LighthouseConfig{AutoConnect: true, Addr: "scpu.top:5504"},
		Forward:    JettyNat.ForwardConfig{On: false, ForwardPath: "./config/forward"},
		Tun: JettyNat.TunConfig{
			On: false, AutoForward: false, IPPool: "192.168.90.0/24", Gateway: "192.168.90.1",
		},
	}
	if err := cfg.Validate(); err != nil {
		return err
	}
	config := ini.Empty()
	if err := ini.ReflectFrom(config, cfg); err != nil {
		return err
	}
	var content bytes.Buffer
	if _, err := config.WriteTo(&content); err != nil {
		return err
	}
	parsed, err := ini.Load(content.Bytes())
	if err != nil {
		return errors.New("generated INI cannot be parsed")
	}
	var roundTrip JettyNat.AppConfig
	if err := parsed.StrictMapTo(&roundTrip); err != nil || roundTrip.Common.Name != cfg.Common.Name || roundTrip.Common.ListenPort != cfg.Common.ListenPort || roundTrip.Key != cfg.Key {
		return errors.New("node name or port cannot be represented in INI")
	}
	whitelistPath := filepath.Join(dir, "whitelist")
	createdWhitelist := false
	if _, err := os.Lstat(whitelistPath); errors.Is(err, os.ErrNotExist) {
		if err := writeNew(whitelistPath, []byte("# pubkey = noteName\n")); err != nil {
			return fmt.Errorf("create whitelist: %w", err)
		}
		createdWhitelist = true
	} else if err != nil {
		return err
	} else {
		info, err := os.Lstat(whitelistPath)
		if err != nil || !info.Mode().IsRegular() {
			return fmt.Errorf("%s must be a regular file", whitelistPath)
		}
		if runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
			return fmt.Errorf("%s must have mode 0600", whitelistPath)
		}
	}
	if err := writeNew(configPath, content.Bytes()); err != nil {
		if createdWhitelist {
			_ = os.Remove(whitelistPath)
		}
		return fmt.Errorf("create core.ini: %w", err)
	}
	return nil
}

func writeNew(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return err
	}
	return nil
}
