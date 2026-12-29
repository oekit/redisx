package ratelimit

import (
	"reflect"

	"github.com/redis/go-redis/v9"
)

// isNilStore 判定 store 是否为 nil（含 typed-nil）：接口恒等判定（store == nil）
// 只挡无类型 nil，挡不住装了 nil 指针的接口值（如 (*redis.Client)(nil)）——
// 放行后首次 Allow/Take 在 go-redis script.Run 内部裸 nil-deref panic，
// 构造期 fail-fast 承诺（#168）失效（redisx#437）。可 nil 的底层种类按
// reflect.IsNil 同判，口径对齐根包 isNilUniversalClient（#431）。
func isNilStore(store redis.Scripter) bool {
	if store == nil {
		return true
	}
	rv := reflect.ValueOf(store)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	}
	return false
}
