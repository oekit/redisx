package ttl

import (
	"math"
	"testing"
	"time"
)

// FuzzTTLMilis：Millis 是脚本内 PX 参数的毫秒量化护栏，属性为
//   - 恒返回 ≥1（亚毫秒/非正值抬到 1ms，Redis 拒绝 PX 0/负值）；
//   - 其余情况等于纳秒数按毫秒截断（向零截断，与 time.Duration.Milliseconds
//     同口径）。
func FuzzTTLMilis(f *testing.F) {
	for _, seed := range []int64{
		0, 1, -1,
		999_999, 1_000_000, 1_000_001,
		-999_999, -1_000_000, -1_000_001,
		int64(24 * time.Hour),
		math.MaxInt64, math.MinInt64,
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, ns int64) {
		got := Millis(time.Duration(ns))
		if got < 1 {
			t.Fatalf("Millis(%dns) = %d, want >= 1（PX 参数不得为 0/负）", ns, got)
		}
		want := ns / int64(time.Millisecond) // Go 整数除法向零截断，与 Milliseconds 同口径
		if want < 1 {
			want = 1
		}
		if got != want {
			t.Fatalf("Millis(%dns) = %d, want %d（max(1, ms)）", ns, got, want)
		}
		if got != maxInt64(1, time.Duration(ns).Milliseconds()) {
			t.Fatalf("Millis(%dns) = %d 与 time.Duration.Milliseconds 口径不一致", ns, got)
		}
	})
}

// maxInt64 是测试内 max 语义（避免为测试引入 min/max 内建之外的依赖）。
func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
