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
