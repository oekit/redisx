package redisx

import (
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"
)

// mustPanicWithRedisx 断言 fn 以包含 want 子串的 panic 文案失败（受控 panic）。
func mustPanicWithRedisx(t *testing.T, want string, fn func()) {
	t.Helper()
	defer func() {
		r := recover()
		if r == nil {
			t.Errorf("期望 panic 含 %q，但未 panic", want)
			return
		}
		msg, ok := r.(string)
		if !ok || !strings.Contains(msg, want) {
			t.Errorf("panic = %v，期望含 %q", r, want)
		}
	}()
	fn()
}

// TestNewClientFromClient_NilClient 回归 redisx#431：NewClientFromClient 对
// redis.UniversalClient 的 nil 校验（含 typed-nil）——此前零校验，(*redis.Client)(nil)
// 甚至裸 nil 都构造成功，首个数据操作在 go-redis 内部裸 nil-deref panic。
func TestNewClientFromClient_NilClient(t *testing.T) {
	const wantMsg = "nil redis.UniversalClient"

	var typedNil *redis.Client // typed-nil：接口非 nil、指针 nil
	mustPanicWithRedisx(t, wantMsg, func() { _ = NewClientFromClient(typedNil) })
	mustPanicWithRedisx(t, wantMsg, func() { _ = NewClientFromClient(nil) })

	// 对照：合法客户端构造成功。
	if c := NewClientFromClient(redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})); c == nil {
		t.Fatal("合法客户端构造返回 nil")
	}
}
