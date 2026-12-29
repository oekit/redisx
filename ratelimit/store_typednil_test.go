package ratelimit

import (
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// mustPanicWith 断言 fn 以包含 want 子串的 panic 文案失败（受控 panic）。
func mustPanicWith(t *testing.T, want string, fn func()) {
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

// TestNewTokenLimiter_TypedNilStorePanics 回归 redisx#437：store 守卫必须
// 与无类型 nil 同判——typed-nil（(*redis.Client)(nil) 装箱成 Scripter）也
// 应在构造期受控 panic，而不是构造成功、首次 Allow 在 go-redis 帧里
// nil-deref（#168 文档承诺的构造期 fail-fast 对 typed-nil 失效）。
func TestNewTokenLimiter_TypedNilStorePanics(t *testing.T) {
	var rdb *redis.Client
	mustPanicWith(t, "ratelimit: store must not be nil", func() {
		_ = NewTokenLimiter(1, 1, rdb, "k")
	})
}

// TestNewPeriodLimit_TypedNilStorePanics 同 TestNewTokenLimiter_TypedNilStorePanics，
// 覆盖 NewPeriodLimit 的同构 store 守卫。
func TestNewPeriodLimit_TypedNilStorePanics(t *testing.T) {
	var rdb *redis.Client
	mustPanicWith(t, "ratelimit: store must not be nil", func() {
		_ = NewPeriodLimit(time.Second, 1, rdb, "k")
	})
}
