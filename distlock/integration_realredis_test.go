//go:build integration

package distlock

// 真实 Redis 集成测试（build tag integration）：miniredis 对 Lua
// unpack/脚本细节与真实 redis-server 有实现差异，本文件把信号量会话纪元、
// 过期槽分块清理（unpack 参数上限）与锁续期的关键契约钉在真实 Redis 7.x 上。
//
// 运行：REDIS_ADDR=127.0.0.1:16379 GOWORK=off go test -tags=integration ./distlock/
// REDIS_ADDR 缺省 127.0.0.1:16379；连接失败整组跳过。

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// realRedisDB 是本包集成测试独占的 DB 序号（理由见 cache 包同名常量：
// `go test ./...` 并行执行各包二进制、共享同一实例，FlushDB 必须按包隔离）。
const realRedisDB = 2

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

// TestRealRedis_SemaphoreSession 在真实 Redis 上走完会话纪元的完整生命周期：
// Acquire 写 owner token/ZSET score → Renew 同时刷新 score 与 owner hash PTTL →
// Release 清空两键 → 同 identifier 新会话接管后，旧会话的 Renew/Release
// 因 token 不匹配成为 no-op，新会话槽保留。同时断言单机下
// ErrKeyNotClusterSafe 不触发（key 为普通形态）。
func TestRealRedis_SemaphoreSession(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()

	const (
		key     = "it:sem:session"
		ident   = "worker-a"
		slotTTL = 2 * time.Minute
	)
	s1 := NewSemaphore(client, key, 2, slotTTL)
	ownerKey := semaphoreOwnerKey(key)

	// --- Acquire：owner hash 字段与 ZSET score 同时落地 ---
	ok, err := s1.Acquire(ctx, ident)
	if err != nil {
		if errors.Is(err, ErrKeyNotClusterSafe) {
			t.Fatalf("单机不得触发 ErrKeyNotClusterSafe: %v", err)
		}
		t.Fatalf("Acquire: %v", err)
	}
	if !ok {
		t.Fatal("Acquire 应成功（空 ZSET、max=2）")
	}
	tokenA, hasA := s1.loadSessionToken(ident)
	if !hasA || tokenA == "" {
		t.Fatal("成功 Acquire 必须登记会话 token")
	}
	if owner, herr := client.HGet(ctx, ownerKey, ident).Result(); herr != nil || owner != tokenA {
		t.Fatalf("owner hash 应绑定本代 token: owner=%q err=%v want=%q", owner, herr, tokenA)
	}
	if pttl, perr := client.PTTL(ctx, ownerKey).Result(); perr != nil || pttl <= 0 {
		t.Fatalf("owner hash 应带 PEXPIRE: pttl=%v err=%v", pttl, perr)
	}
	scoreBefore, err := client.ZScore(ctx, key, ident).Result()
	if err != nil || scoreBefore <= 0 {
		t.Fatalf("ZSET score 应存在: score=%v err=%v", scoreBefore, err)
	}

	// --- Renew：score 前移、owner hash PEXPIRE 刷新 ---
	time.Sleep(20 * time.Millisecond)
	ok, err = s1.Renew(ctx, ident)
	if err != nil || !ok {
		t.Fatalf("Renew 本代会话应成功: ok=%v err=%v", ok, err)
	}
	scoreAfter, err := client.ZScore(ctx, key, ident).Result()
	if err != nil {
		t.Fatalf("renew 后 ZScore: %v", err)
	}
	if scoreAfter <= scoreBefore {
		t.Fatalf("Renew 应把 score 前移: before=%v after=%v", scoreBefore, scoreAfter)
	}
	if pttl, perr := client.PTTL(ctx, ownerKey).Result(); perr != nil || pttl <= 0 {
		t.Fatalf("Renew 应刷新 owner hash PEXPIRE: pttl=%v err=%v", pttl, perr)
	}

	// --- Release：ZSET 成员与 owner 字段同时消失（空容器键被 Redis 回收）---
	if rerr := s1.Release(ctx, ident); rerr != nil {
		t.Fatalf("Release: %v", rerr)
	}
	if _, zerr := client.ZScore(ctx, key, ident).Result(); !errors.Is(zerr, redis.Nil) {
		t.Fatalf("Release 后 ZSET 成员应删除: err=%v", zerr)
	}
	if _, herr := client.HGet(ctx, ownerKey, ident).Result(); !errors.Is(herr, redis.Nil) {
		t.Fatalf("Release 后 owner 字段应删除: err=%v", herr)
	}
	if n, eerr := client.Exists(ctx, key, ownerKey).Result(); eerr != nil || n != 0 {
		t.Fatalf("两个空容器键都应不存在: exists=%d err=%v", n, eerr)
	}

	// --- 同 identifier 二次 Acquire（新会话）---
	if ok, aerr := s1.Acquire(ctx, ident); aerr != nil || !ok {
		t.Fatalf("re-Acquire: ok=%v err=%v", ok, aerr)
	}
	tokenA2, _ := s1.loadSessionToken(ident)
	if tokenA2 == "" || tokenA2 == tokenA {
		t.Fatalf("二次 Acquire 必须生成新 token（old=%q new=%q）", tokenA, tokenA2)
	}

	// 另一个实例用同一 identifier 接管（真实多实例「新会话覆盖旧会话」）。
	s2 := NewSemaphore(client, key, 2, slotTTL)
	if ok, aerr := s2.Acquire(ctx, ident); aerr != nil || !ok {
		t.Fatalf("s2 接管 Acquire: ok=%v err=%v", ok, aerr)
	}
	tokenB, _ := s2.loadSessionToken(ident)
	if tokenB == "" || tokenB == tokenA2 {
		t.Fatalf("s2 必须持有不同的会话 token（s1=%q s2=%q）", tokenA2, tokenB)
	}

	// 旧会话的 Renew 因 token 不匹配返回 false。
	if ok, rerr := s1.Renew(ctx, ident); rerr != nil || ok {
		t.Fatalf("旧会话 Renew 必须失败: ok=%v err=%v", ok, rerr)
	}
	// 旧会话的 Release 在脚本层观察到 token 不匹配（返回 0），槽位不删。
	removed, err := semaphoreReleaseScript.Run(ctx, client, s1.semaphoreKeys(), ident, tokenA2).Int64()
	if err != nil {
		t.Fatalf("旧 token 释放脚本: %v", err)
	}
	if removed != 0 {
		t.Fatalf("旧 token 释放必须返回 0（token 不匹配），got %d", removed)
	}
	// 公共 API 的 Release 同样是 no-op（本实例本代会话已失效）。
	if err := s1.Release(ctx, ident); err != nil {
		t.Fatalf("旧会话 Release 应幂等成功: %v", err)
	}

	// 新会话槽位完好：ZSET 成员/score、owner token 都保留。
	if score, zerr := client.ZScore(ctx, key, ident).Result(); zerr != nil || score <= 0 {
		t.Fatalf("旧会话 Release 误删了新会话槽位: score=%v err=%v", score, zerr)
	}
	if owner, herr := client.HGet(ctx, ownerKey, ident).Result(); herr != nil || owner != tokenB {
		t.Fatalf("owner 应仍是新会话 token: owner=%q err=%v want=%q", owner, herr, tokenB)
	}
	// 新会话仍可续期与释放。
	if ok, rerr := s2.Renew(ctx, ident); rerr != nil || !ok {
		t.Fatalf("新会话 Renew: ok=%v err=%v", ok, rerr)
	}
	if err := s2.Release(ctx, ident); err != nil {
		t.Fatalf("新会话 Release: %v", err)
	}
	if n, err := client.Exists(ctx, key, ownerKey).Result(); err != nil || n != 0 {
		t.Fatalf("最终两键都应不存在: exists=%d err=%v", n, err)
	}
}

// TestRealRedis_SemaphoreExpiredBatch 在真实 Redis 上验证过期槽的分块清理：
// 700 个过期成员跨 3 轮（256+256+188）走 Lua unpack 批量 ZREM/HDEL，Cleanup
// 与 Acquire 两条路径都必须全清且 owner hash 无残留。
func TestRealRedis_SemaphoreExpiredBatch(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()

	const key = "it:sem:batch"
	s := NewSemaphore(client, key, 1, time.Minute)
	ownerKey := semaphoreOwnerKey(key)

	seed := func(n int) {
		t.Helper()
		score := float64(time.Now().Add(-time.Minute).UnixMilli())
		members := make([]redis.Z, 0, n)
		fields := make(map[string]any, n)
		for i := 0; i < n; i++ {
			member := fmt.Sprintf("expired-%04d", i)
			members = append(members, redis.Z{Score: score, Member: member})
			fields[member] = "stale-token"
		}
		if err := client.ZAdd(ctx, key, members...).Err(); err != nil {
			t.Fatalf("seed ZAdd: %v", err)
		}
		if err := client.HSet(ctx, ownerKey, fields).Err(); err != nil {
			t.Fatalf("seed HSet: %v", err)
		}
	}

	// --- Cleanup 路径：700 个过期成员（跨 3 个 256 批）---
	const expired = 700
	seed(expired)
	n, err := s.Cleanup(ctx, 0)
	if err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if n != expired {
		t.Fatalf("Cleanup 应清除全部 %d 个过期成员，got %d", expired, n)
	}
	if zc, eerr := client.ZCard(ctx, key).Result(); eerr != nil || zc != 0 {
		t.Fatalf("清理后 ZSET 应为空: zcard=%d err=%v", zc, eerr)
	}
	if n, eerr := client.Exists(ctx, key, ownerKey).Result(); eerr != nil || n != 0 {
		t.Fatalf("清理后 ZSET/owner hash 两键都应不存在: exists=%d err=%v", n, eerr)
	}

	// --- Acquire 路径：同样跨批清完后仍能占槽 ---
	seed(expired)
	ok, err := s.Acquire(ctx, "live")
	if err != nil || !ok {
		t.Fatalf("批量清理后 Acquire: ok=%v err=%v", ok, err)
	}
	members, err := client.ZRange(ctx, key, 0, -1).Result()
	if err != nil {
		t.Fatalf("ZRange: %v", err)
	}
	if len(members) != 1 || members[0] != "live" {
		t.Fatalf("ZSET 应只剩 live，got %v", members)
	}
	fields, err := client.HKeys(ctx, ownerKey).Result()
	if err != nil {
		t.Fatalf("HKeys: %v", err)
	}
	if len(fields) != 1 || fields[0] != "live" {
		t.Fatalf("owner hash 应只剩 live，got %v", fields)
	}
}

// TestRealRedis_LockerRenew 在真实 Redis 上验证锁续期脚本：正确 owner 的
// Renew 返回 true 且 TTL 刷新；错误 owner 不能续期；Unlock 后 Renew 返回 false。
func TestRealRedis_LockerRenew(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()

	locker := NewRedisLocker(client, WithPrefix("it-lock"))
	const key = "resource"

	owner, err := locker.TryLock(ctx, key, 30*time.Second)
	if err != nil || owner == "" {
		t.Fatalf("TryLock: owner=%q err=%v", owner, err)
	}
	lockKey := locker.lockKey(key)
	if v, gerr := client.Get(ctx, lockKey).Result(); gerr != nil || v != owner {
		t.Fatalf("锁值应是 ownerID: value=%q err=%v want=%q", v, gerr, owner)
	}
	pttlBefore, err := client.PTTL(ctx, lockKey).Result()
	if err != nil || pttlBefore <= 0 || pttlBefore > 30*time.Second {
		t.Fatalf("初次 TTL 应在 (0, 30s]: pttl=%v err=%v", pttlBefore, err)
	}

	// 错误 owner 不能续期（脚本内 GET 比对）。
	if ok, rerr := locker.Renew(ctx, key, owner+"-other", 2*time.Minute); rerr != nil || ok {
		t.Fatalf("错误 owner 的 Renew 必须失败: ok=%v err=%v", ok, rerr)
	}

	// 正确 owner：Renew 成功、TTL 刷新到新时长、值不变。
	if ok, rerr := locker.Renew(ctx, key, owner, 2*time.Minute); rerr != nil || !ok {
		t.Fatalf("Renew: ok=%v err=%v", ok, rerr)
	}
	pttlAfter, err := client.PTTL(ctx, lockKey).Result()
	if err != nil {
		t.Fatalf("renew 后 PTTL: %v", err)
	}
	if pttlAfter <= pttlBefore {
		t.Fatalf("Renew 应刷新 TTL: before=%v after=%v", pttlBefore, pttlAfter)
	}
	if pttlAfter > 2*time.Minute {
		t.Fatalf("Renew 后的 TTL 不应超过新时长: pttl=%v", pttlAfter)
	}
	if v, gerr := client.Get(ctx, lockKey).Result(); gerr != nil || v != owner {
		t.Fatalf("Renew 不得改写锁值: value=%q err=%v want=%q", v, gerr, owner)
	}

	// Unlock 删除锁；之后再 Renew 返回 false（键已不存在）。
	if err := locker.Unlock(ctx, key, owner); err != nil {
		t.Fatalf("Unlock: %v", err)
	}
	if n, err := client.Exists(ctx, lockKey).Result(); err != nil || n != 0 {
		t.Fatalf("Unlock 后锁键应不存在: exists=%d err=%v", n, err)
	}
	if ok, rerr := locker.Renew(ctx, key, owner, time.Minute); rerr != nil || ok {
		t.Fatalf("Unlock 后 Renew 必须返回 false: ok=%v err=%v", ok, rerr)
	}
}

// TestRealRedis_SemaphoreKeyNotClusterSafeStandalone 钉住「单机不得误报」：
// 含 '}' 且无有效 hash tag 的 key 在 Cluster 下无法与 owner 键同 slot
// （validate 返回 ErrKeyNotClusterSafe），但单机/哨兵/主从必须正常放行。
func TestRealRedis_SemaphoreKeyNotClusterSafeStandalone(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()

	// semaphoreOwnerKey("it:sem:a}b") 退化为普通后缀，两键在单机无 slot 约束。
	s := NewSemaphore(client, "it:sem:a}b", 1, time.Minute)
	ok, err := s.Acquire(ctx, "standalone")
	if errors.Is(err, ErrKeyNotClusterSafe) {
		t.Fatalf("单机 Acquire 不得触发 ErrKeyNotClusterSafe: %v", err)
	}
	if err != nil || !ok {
		t.Fatalf("单机 Acquire 应正常成功: ok=%v err=%v", ok, err)
	}
	if err := s.Release(ctx, "standalone"); err != nil {
		t.Fatalf("Release: %v", err)
	}
}
