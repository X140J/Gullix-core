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
	"encoding/json"
	"net"
	"strings"
	"sync"
	"testing"
)

func TestConnStatusStringMapping(t *testing.T) {
	cases := []struct {
		status ConnStatus
		want   string
	}{
		{Offline, "Offline"},
		{Online, "Online"},
		{Handshaking, "Handshaking"},
		{Unknown, "Unknown"},
		{ConnStatus(99), "ConnStatus(99)"},
	}
	for _, c := range cases {
		if got := c.status.String(); got != c.want {
			t.Fatalf("ConnStatus(%d).String() = %q, want %q", int(c.status), got, c.want)
		}
	}
}

// 零值必须是 Offline：未初始化的 Info 只能被当作离线，不能意外暴露成“在线”。
func TestConnStatusZeroValueIsOffline(t *testing.T) {
	var zero ConnStatus
	if zero != Offline {
		t.Fatalf("zero ConnStatus = %s, want Offline", zero)
	}
	var info Info
	if got := info.GetStatus(); got != Offline {
		t.Fatalf("zero Info status = %s, want Offline", got)
	}
}

// 对外边界（gRPC DTO / 历史记录）必须永远是稳定字符串，不能因为换成 int 枚举而改变线上格式。
func TestInfoStatusSerializesAsStableString(t *testing.T) {
	info := &Info{
		Name:      "node-a",
		PublicKey: strings.Repeat("ab", 32),
		Status:    Online,
		Addr:      &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 5502},
	}

	dto := info.ToDTO()
	if dto.GetStatus() != "Online" {
		t.Fatalf("ToDTO status = %q, want \"Online\"", dto.GetStatus())
	}

	history := ExtractToHistory(info)
	if history.Status != "Online" {
		t.Fatalf("history status = %q, want \"Online\"", history.Status)
	}
	raw, err := json.Marshal(history)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"status":"Online"`) {
		t.Fatalf("history json lost string status: %s", raw)
	}

	info.SetStatus(Handshaking)
	if got := info.ToDTO().GetStatus(); got != "Handshaking" {
		t.Fatalf("ToDTO status after SetStatus = %q, want \"Handshaking\"", got)
	}
}

// 状态读写必须始终经 info.mu，混用 m.mu 会造成与心跳协程的数据竞争；
// 这里配合 -race 覆盖并发读写路径。
func TestInfoStatusAccessorsAreRaceFree(t *testing.T) {
	info := &Info{
		Name:      "node-a",
		PublicKey: strings.Repeat("cd", 32),
		Status:    Offline,
		Addr:      &net.UDPAddr{IP: net.IPv4(192, 0, 2, 2), Port: 5502},
	}
	statuses := []ConnStatus{Offline, Online, Handshaking, Unknown}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for n := 0; n < 200; n++ {
				info.SetStatus(statuses[(seed+n)%len(statuses)])
				_ = info.GetStatus()
				_ = info.ToDTO()
				_ = ExtractToHistory(info)
			}
		}(i)
	}
	wg.Wait()
}
