package distlock

import (
	"reflect"

	"github.com/oekit/logx"
)

// isNilLogger 判定 lg 是否为 nil（含 typed-nil）：接口恒等判定（lg == nil）只挡
// 无类型 nil，挡不住装了 nil 指针的 logx.Logger 实现（如 (*hostLogger)(nil)）——
// 放行后 WithLogger / WithSemaphoreLogger 会把它装成实例 logger、logr() 原样
// 返回，首次告警调用在 typed-nil 上 nil 解引用 panic（Semaphore.Release 同步
// panic，续期 watchdog 的告警 panic 被 async.GoSafe 收编后静默死亡，#442）。
// 可 nil 的底层种类按 reflect.IsNil 同判，口径对齐 ratelimit 的 isNilStore
// （#437）与根包 isNilUniversalClient（#431）。
func isNilLogger(lg logx.Logger) bool {
	if lg == nil {
		return true
	}
	rv := reflect.ValueOf(lg)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	}
	return false
}
