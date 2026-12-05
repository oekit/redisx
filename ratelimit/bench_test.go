package ratelimit

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// BenchmarkPeriodLimit_Take 测固定窗口限流热路径：单次 Lua 脚本往返
// （INCR + 首次 EXPIRE + 状态码）。quota 取足够大，基准期内恒为 Allowed，
// 覆盖最常用的放行分支；OverQuota 分支只差一次比较，无独立命令开销。
func BenchmarkPeriodLimit_Take(b *testing.B) {
	mr := miniredis.RunT(b)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b.Cleanup(func() { _ = c.Close() })

	l := NewPeriodLimit(time.Second, 1_000_000, c, "bench")
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		code, err := l.Take(ctx, "hot")
		if err != nil {
			b.Fatalf("Take: %v", err)
		}
		if code == Unknown {
			b.Fatalf("Take returned Unknown without error")
		}
	}
}
