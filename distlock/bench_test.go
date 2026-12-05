package distlock

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// newBenchRedis 启动 benchmark 专用的 miniredis 与 go-redis client。
// miniredis 是进程内单线程服务端，数字代表「协议编解码 + 脚本执行 + 客户端
// 往返」的库内固定成本基线，不含真实网络 RTT；跨版本对比时后端一致即可。
func newBenchRedis(b *testing.B) redis.UniversalClient {
	b.Helper()
	mr := miniredis.RunT(b)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b.Cleanup(func() { _ = c.Close() })
	return c
}

// BenchmarkLocker_TryLockUnlock 测分布式锁热路径：SetNX 抢锁 + Lua CAS 解锁
// 一次完整往返（无自动续期状态机，纯命令开销）。
func BenchmarkLocker_TryLockUnlock(b *testing.B) {
	c := newBenchRedis(b)
	l := NewRedisLocker(c)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ownerID, err := l.TryLock(ctx, "bench-lock-key", time.Minute)
		if err != nil {
			b.Fatalf("TryLock: %v", err)
		}
		if err := l.Unlock(ctx, "bench-lock-key", ownerID); err != nil {
			b.Fatalf("Unlock: %v", err)
		}
	}
}

// BenchmarkSemaphore_AcquireRelease 测信号量热路径：ZSET 原子占槽 + 按 token
// 幂等释放（无自动续期，纯脚本往返）。
func BenchmarkSemaphore_AcquireRelease(b *testing.B) {
	c := newBenchRedis(b)
	s := NewSemaphore(c, "bench:sem", 1, time.Minute)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ok, err := s.Acquire(ctx, "bench-worker")
		if err != nil || !ok {
			b.Fatalf("Acquire: ok=%v err=%v", ok, err)
		}
		if err := s.Release(ctx, "bench-worker"); err != nil {
			b.Fatalf("Release: %v", err)
		}
	}
}
