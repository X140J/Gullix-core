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
	"strings"
	"testing"
)

func TestEnabledForwardConfigMustBeReadableAndValid(t *testing.T) {
	for _, rules := range []string{"missing", "{broken", `{"bad":null}`, `{"bad":{"lAddr":"127.0.0.1:80","proto":"invalid"}}`} {
		t.Run(rules, func(t *testing.T) {
			t.Chdir(t.TempDir())
			text := strings.Replace(startupConfigText(t), "[ForwardConfig]\nOn = false", "[ForwardConfig]\nOn = true\nForwardPath = ./rules/forward", 1)
			if err := os.WriteFile("core.ini", []byte(text), 0600); err != nil {
				t.Fatal(err)
			}
			if rules != "missing" {
				if err := os.Mkdir("rules", 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile("rules/forward", []byte(rules), 0600); err != nil {
					t.Fatal(err)
				}
			}
			_, err := LoadConfig("core.ini")
			if err == nil || !strings.Contains(err.Error(), "ForwardConfig.ForwardPath") {
				t.Fatalf("expected forward configuration error, got %v", err)
			}
			if rules == "missing" {
				if _, err := os.Stat("rules"); !os.IsNotExist(err) {
					t.Fatal("startup created rule directory")
				}
			}
		})
	}
}
