//go:build integration

package ratelimit

// 真实 Redis 集成测试（build tag integration）：固定窗口的 TTL 修复分支
// （无 TTL 存量键补 EXPIRE、已有 TTL 不重置窗口）与令牌桶的双 key TTL 落地，
// 在真实 redis-server（Redis 7.x）上复核——TTL 语义（-1/-2 与秒级精度）是
// miniredis 最容易与真实平台分叉的部分。
//
// 运行：REDIS_ADDR=127.0.0.1:16379 GOWORK=off go test -tags=integration ./ratelimit/
// REDIS_ADDR 缺省 127.0.0.1:16379；连接失败整组跳过。

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// realRedisDB 是本包集成测试独占的 DB 序号（理由见 cache 包同名常量：
// `go test ./...` 并行执行各包二进制、共享同一实例，FlushDB 必须按包隔离）。
const realRedisDB = 3

// newRealRedisClient 连接真实 Redis 并做每测试前的 FlushDB；不可达时 Skip。
func newRealRedisClient(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:16379"
	}
	client := redis.NewClient(&redis.Options{
		Addr:         addr,
		DB:           realRedisDB,
		DialTimeout:  time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
		MaxRetries:   -1,
	})
	ctx := context.Background()
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		t.Skipf("integration: redis 不可用（REDIS_ADDR=%s）: %v", addr, err)
	}
	t.Cleanup(func() { _ = client.Close() })
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("integration: FlushDB(db=%d): %v", realRedisDB, err)
	}
	return client
}

// TestRealRedis_PeriodTTLRepair 钉住 v0.17.0 P2-8 的真实 TTL 语义：
//   - 存量计数键无 TTL（历史缺陷/手工写入）时，Take 必须补上 EXPIRE；
//   - 已有 TTL 时再 Take 不得重置窗口（固定窗口边界由首个请求决定，
//     剩余 TTL 只减不增）。
func TestRealRedis_PeriodTTLRepair(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()

	l := NewPeriodLimit(time.Minute, 5, client, "it:period")
	fullKey := l.fullKey("k")

	// 造一个「永久」计数键：真实 Redis 对无 TTL 的键 TTL 返回 -1。
	if err := client.Set(ctx, fullKey, 3, 0).Err(); err != nil {
		t.Fatalf("seed counter: %v", err)
	}
	if ttl, err := client.TTL(ctx, fullKey).Result(); err != nil || ttl >= 0 {
		t.Fatalf("前提破坏：种子键应无 TTL: ttl=%v err=%v", ttl, err)
	}

	// 首次 Take：计数 3→4，未达配额 5，允许；TTL 修复分支应补上窗口。
	code, err := l.Take(ctx, "k")
	if err != nil || code != Allowed {
		t.Fatalf("首次 Take 应允许（4 < 5）: code=%v err=%v", code, err)
	}
	ttl, err := client.PTTL(ctx, fullKey).Result()
	if err != nil {
		t.Fatalf("PTTL: %v", err)
	}
	if ttl <= 0 || ttl > time.Minute {
		t.Fatalf("无 TTL 存量键应被补上窗口 TTL（0, 1m]: pttl=%v", ttl)
	}

	// 已有 TTL（把剩余窗口缩到 5s）：再 Take 不得重置为整窗 60s。
	if perr := client.PExpire(ctx, fullKey, 5*time.Second).Err(); perr != nil {
		t.Fatalf("PExpire: %v", perr)
	}
	code, err = l.Take(ctx, "k")
	if err != nil || code != HitQuota {
		t.Fatalf("第二次 Take 应恰好命中配额（5 == 5）: code=%v err=%v", code, err)
	}
	ttlAfter, err := client.PTTL(ctx, fullKey).Result()
	if err != nil {
		t.Fatalf("PTTL after: %v", err)
	}
	if ttlAfter <= 0 || ttlAfter > 5*time.Second {
		t.Fatalf("已有 TTL 的键不得被重置窗口（应 <= 5s，重置则约 60s）: pttl=%v", ttlAfter)
	}
	if ttlAfter >= ttl {
		t.Fatalf("剩余 TTL 只减不增: 首轮=%v 次轮=%v", ttl, ttlAfter)
	}
	if cnt, gerr := client.Get(ctx, fullKey).Int64(); gerr != nil || cnt != 5 {
		t.Fatalf("计数应为 5: cnt=%d err=%v", cnt, gerr)
	}
}

// TestRealRedis_TokenLimiter 在真实 Redis 上复核令牌桶脚本：初始满桶允许一次
// N 令牌请求、耗尽后拒绝；tokens/ts 两个 key 都带 2×fill_time 的 TTL。
func TestRealRedis_TokenLimiter(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()

	// rate=1/s，burst=3 ⇒ fill_time=3s，脚本 TTL=max(1, floor(3*2))=6s。
	l := NewTokenLimiter(1, 3, client, "it:token")

	if !l.AllowN(ctx, 3) {
		t.Fatal("初始满桶应允许一次 3 令牌的请求")
	}
	if l.AllowN(ctx, 3) {
		t.Fatal("令牌耗尽后 3 令牌的请求必须被拒绝（单次立即判定，回补不足以凑满 3）")
	}
	if !l.AllowN(ctx, 0) {
		t.Fatal("n <= 0 恒放行")
	}

	for _, key := range []string{l.tokenKey, l.timestampKey} {
		ttl, err := client.TTL(ctx, key).Result()
		if err != nil {
			t.Fatalf("TTL %q: %v", key, err)
		}
		if ttl <= 0 || ttl > 6*time.Second {
			t.Fatalf("%q 的 TTL 应在 (0, 6s]（SETEX 落地）: ttl=%v", key, ttl)
		}
	}
}
