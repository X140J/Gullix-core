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

package engine

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// 当服务端还没有配置 PassKey（默认配置就是空）时，任何未携带密钥的请求
// 都必须被拒绝，不能因为"空 == 空"而放行。
func TestCheckAuthRejectsWhenServerPassKeyIsEmpty(t *testing.T) {
	CorePassKey = ""

	r := httptest.NewRequest(http.MethodPost, "/api/execute", nil)
	if checkAuth(r) {
		t.Fatal("服务端 PassKey 为空时，未携带密钥的请求必须被拒绝")
	}
}

func TestCheckAuthRejectsWrongKey(t *testing.T) {
	CorePassKey = "correct-key"

	r := httptest.NewRequest(http.MethodPost, "/api/execute", nil)
	if checkAuth(r) {
		t.Fatal("未携带密钥的请求必须被拒绝")
	}

	r.Header.Set("X-Gullix-Key", "wrong-key")
	if checkAuth(r) {
		t.Fatal("错误密钥必须被拒绝")
	}
}

func TestCheckAuthAcceptsCorrectKey(t *testing.T) {
	CorePassKey = "correct-key"

	r := httptest.NewRequest(http.MethodPost, "/api/execute", nil)
	r.Header.Set("X-Gullix-Key", "correct-key")
	if !checkAuth(r) {
		t.Fatal("正确密钥应当被放行")
	}
}
