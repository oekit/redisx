package cache

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// newBenchRedisClient 启动 benchmark 专用的 miniredis 与 go-redis client。
func newBenchRedisClient(b *testing.B) *redis.Client {
	b.Helper()
	mr := miniredis.RunT(b)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	b.Cleanup(func() { _ = c.Close() })
	return c
}

// BenchmarkRedisCache_GetHit 测缓存命中热路径：GET + JSON 反序列化一次往返。
func BenchmarkRedisCache_GetHit(b *testing.B) {
	c := NewRedisCache[testUser](newBenchRedisClient(b), RedisConfig[testUser]{
		Prefix: "bench:get:",
		TTL:    time.Hour,
	})
	ctx := context.Background()
	if err := c.Set(ctx, "hit", &testUser{ID: 1, Name: "alice"}); err != nil {
		b.Fatalf("Set: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, err := c.Get(ctx, "hit")
		if err != nil || v == nil {
			b.Fatalf("Get: v=%v err=%v", v, err)
		}
	}
}

// BenchmarkRedisCache_GetOrLoadMiss 测 miss 回源热路径：世代快照脚本 +
// Source + 序列化回填（每个迭代用唯一 key，确保始终走 miss 分支）。
func BenchmarkRedisCache_GetOrLoadMiss(b *testing.B) {
	c := NewRedisCache[testUser](newBenchRedisClient(b), RedisConfig[testUser]{
		Prefix: "bench:miss:",
		TTL:    time.Hour,
		Source: func(context.Context, string) (*testUser, error) {
			return &testUser{ID: 1, Name: "loaded"}, nil
		},
	})
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := c.GetOrLoad(ctx, fmt.Sprintf("k-%d", i)); err != nil {
			b.Fatalf("GetOrLoad: %v", err)
		}
	}
}
