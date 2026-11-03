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
