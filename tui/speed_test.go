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

package tui

import (
	"strings"
	"testing"
)

func TestFormatBytesPerSecUnitBoundaries(t *testing.T) {
	cases := []struct {
		bytes uint64
		want  string
	}{
		{0, "0 B/s"},
		{1, "1 B/s"},
		{1000, "1000 B/s"},
		{1023, "1023 B/s"},
		{1024, "1.00 KB/s"},
		{1536, "1.50 KB/s"},
		{1024 * 1024, "1.00 MB/s"},
		{1024 * 1024 * 1024, "1.00 GB/s"},
	}
	for _, tc := range cases {
		got := strings.TrimSpace(FormatBytesPerSec(tc.bytes))
		if got != tc.want {
			t.Errorf("%d bytes/s: got %q, want %q", tc.bytes, got, tc.want)
		}
		t.Logf("%d bytes/s -> %s", tc.bytes, got)
	}
}
