package JettyNat

import "testing"

// 畸形/恶意载荷不得让核心进程 panic（nil 解引用、下标越界）。
func TestJettyForwardHandlerRejectsMalformedPayload(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("解析畸形载荷时 panic 了: %v", r)
		}
	}()

	info := &Info{}
	if err := JettyForwardHandler(info, Msg{Data: []byte("not-json")}); err == nil {
		t.Fatal("畸形载荷应当返回错误")
	}
}

func TestJettyForwardHandlerRejectsEmptyPayload(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("空载荷时 panic 了: %v", r)
		}
	}()

	info := &Info{}
	if err := JettyForwardHandler(info, Msg{}); err == nil {
		t.Fatal("空载荷应当返回错误")
	}
}

func TestJettForwardByLAddrProtoHandlerRejectsMalformedName(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("畸形 message 导致 panic: %v", r)
		}
	}()

	info := &Info{}
	for _, name := range []string{"", "only-one", "two|parts"} {
		if err := JettForwardByLAddrProtoHandler(info, Msg{Message: name}); err == nil {
			t.Fatalf("message=%q 应当返回错误而不是继续执行", name)
		}
	}
}
