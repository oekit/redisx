package distlock

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/oekit/redisx/internal/redisslot"
)

// --- v0.19.0：WithSemaphorePrefix（Semaphore 命名空间前缀） ---
//
// 有效 key = prefix=="" ? key : prefix+":"+key；空串/未设置 = 不加前缀
// （保持 v0.18 行为）。owner 旁路键由有效键推导，全部脚本与同 slot 校验
// 统一看到加前缀后的形态。

// TestSemaphore_FullKey_PrefixSemantics 钉住 fullKey 的拼接口径（空串 =
// 不加前缀，与 RedisLocker.WithPrefix("") 的 ":key" 历史怪癖不同）。
func TestSemaphore_FullKey_PrefixSemantics(t *testing.T) {
	cases := []struct {
		name       string
		prefix     string
		key        string
		want       string
		withOption bool
	}{
		{"未设置（默认）", "", "git-sync", "git-sync", false},
		{"显式空串=不加前缀", "", "git-sync", "git-sync", true},
		{"普通前缀", "quota", "git-sync", "quota:git-sync", true},
		{"前缀尾冒号原样拼接", "quota:", "git-sync", "quota::git-sync", true},
		{"hash-tag 前缀", "{tenant}:", "sem", "{tenant}::sem", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var opts []SemaphoreOption
			if tc.withOption {
				opts = append(opts, WithSemaphorePrefix(tc.prefix))
			}
			s := NewSemaphore(nil, tc.key, 1, time.Minute, opts...)
			if got := s.fullKey(); got != tc.want {
				t.Fatalf("fullKey() = %q, want %q", got, tc.want)
			}
			keys := s.semaphoreKeys()
			if keys[0] != tc.want {
				t.Fatalf("semaphoreKeys()[0] = %q, want effective key %q", keys[0], tc.want)
			}
			if wantOwner := semaphoreOwnerKey(tc.want); keys[1] != wantOwner {
				t.Fatalf("semaphoreKeys()[1] = %q, want owner key %q (derived from effective key)", keys[1], wantOwner)
			}
		})
	}

	// 未传选项的构造器零值即无前缀：v0.18 行为不变。
	if s := NewSemaphore(nil, "plain", 1, time.Minute); s.keyPrefix != "" {
		t.Fatalf("default keyPrefix must be empty, got %q", s.keyPrefix)
	}
}

// TestSemaphore_Prefix_RedisKeysAndLifecycle 白盒断言实际 Redis 键：
// Acquire/Renew/Release 全部落在 prefix+":"+key 与同源 owner 键上，原始
// key 从不出现。
func TestSemaphore_Prefix_RedisKeysAndLifecycle(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	ctx := context.Background()

	s := NewSemaphore(c, "git-sync", 2, time.Minute, WithSemaphorePrefix("quota"))
	effective := s.fullKey()
	ownerKey := semaphoreOwnerKey(effective)
	if effective != "quota:git-sync" {
		t.Fatalf("fullKey() = %q, want quota:git-sync", effective)
	}
	if ownerKey != "{quota:git-sync}:owner" {
		t.Fatalf("owner key = %q, want {quota:git-sync}:owner", ownerKey)
	}

	if ok, err := s.Acquire(ctx, "worker-1"); err != nil || !ok {
		t.Fatalf("Acquire: ok=%v err=%v", ok, err)
	}
	members, err := mr.ZMembers(effective)
	if err != nil {
		t.Fatalf("ZMembers(%q): %v", effective, err)
	}
	if len(members) != 1 || members[0] != "worker-1" {
		t.Fatalf("prefixed ZSET %q members = %v, want [worker-1]", effective, members)
	}
	fields, err := mr.HKeys(ownerKey)
	if err != nil {
		t.Fatalf("HKeys(%q): %v", ownerKey, err)
	}
	if len(fields) != 1 || fields[0] != "worker-1" {
		t.Fatalf("owner hash %q fields = %v, want [worker-1]", ownerKey, fields)
	}
	// 原始 key / 原始 owner 键从未被写入。
	for _, leaked := range []string{"git-sync", "git-sync:owner"} {
		if mr.Exists(leaked) {
			t.Fatalf("unprefixed key %q must never be written, keys=%v", leaked, mr.Keys())
		}
	}

	if ok, err := s.Renew(ctx, "worker-1"); err != nil || !ok {
		t.Fatalf("Renew must hit the prefixed slot: ok=%v err=%v", ok, err)
	}
	if n, err := s.Cleanup(ctx, 0); err != nil || n != 0 {
		t.Fatalf("Cleanup(live slots) = (%d, %v), want (0, nil)", n, err)
	}

	if err := s.Release(ctx, "worker-1"); err != nil {
		t.Fatalf("Release: %v", err)
	}
	for _, gone := range []string{effective, ownerKey} {
		if mr.Exists(gone) {
			t.Fatalf("key %q must be removed after Release, keys=%v", gone, mr.Keys())
		}
	}
}

// TestSemaphore_Prefix_CleanupUsesEffectiveKey Cleanup 的过期槽计数来自
// 加前缀后的 ZSET：原始 key 不存在、前缀键被清空。
func TestSemaphore_Prefix_CleanupUsesEffectiveKey(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	ctx := context.Background()

	s := NewSemaphore(c, "sem", 1, 100*time.Millisecond, WithSemaphorePrefix("quota"))
	clock := time.Unix(1_000_000, 0)
	s.now = func() time.Time { return clock }

	if ok, err := s.Acquire(ctx, "a"); err != nil || !ok {
		t.Fatalf("Acquire: ok=%v err=%v", ok, err)
	}
	clock = clock.Add(150 * time.Millisecond) // 越过 slotTTL

	n, err := s.Cleanup(ctx, 0)
	if err != nil || n != 1 {
		t.Fatalf("Cleanup = (%d, %v), want (1, nil) from prefixed ZSET", n, err)
	}
	if mr.Exists(s.fullKey()) || mr.Exists(semaphoreOwnerKey(s.fullKey())) {
		t.Fatalf("prefixed ZSET/owner hash must be empty after cleanup, keys=%v", mr.Keys())
	}
	if mr.Exists("sem") || mr.Exists("sem:owner") {
		t.Fatalf("unprefixed keys must never exist, keys=%v", mr.Keys())
	}
}

// TestSemaphore_Prefix_HashTagClusterSafe 带 hash-tag 的前缀让全部键共享
// tag：redisslot 实算同槽，分片客户端的前置校验放行（不需要真集群）。
func TestSemaphore_Prefix_HashTagClusterSafe(t *testing.T) {
	c := newUnreachableClusterClient(t)
	cases := []struct {
		name   string
		prefix string
		key    string
	}{
		{"tag 前缀 + 普通 key", "{tenant}:", "sem"},
		{"普通前缀 + tag key", "quota", "{git-sync}"},
		{"tag 前缀修饰病态 key", "{tenant}:", "a}b"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := NewSemaphore(c, tc.key, 1, time.Minute, WithSemaphorePrefix(tc.prefix))
			keys := s.semaphoreKeys()
			if !redisslot.SameSlot(keys...) {
				t.Fatalf("effective keys must share slot: key=%q owner=%q slots=(%d,%d)",
					keys[0], keys[1], redisslot.HashSlot(keys[0]), redisslot.HashSlot(keys[1]))
			}
			// 纯函数校验：不发起任何连接，只实算同 slot。
			if err := s.checkClusterSafeKeys(); err != nil {
				t.Fatalf("hash-tag prefix %q must pass cluster-safety validation, got %v", tc.prefix, err)
			}
		})
	}
}

// TestSemaphore_Prefix_PathologicalKey_FailsFast 前缀不会掩盖病态键：
// prefix+":"+key 仍含 '}' 且无有效 tag 时，分片客户端下统一返回
// ErrKeyNotClusterSafe，错误文案携带**有效键**（而不是原始 key）。
func TestSemaphore_Prefix_PathologicalKey_FailsFast(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	ctx := context.Background()

	// 单机客户端不受同 slot 约束：加前缀后照常可用（行为与无前缀一致）。
	local := NewSemaphore(c, "a}b", 1, time.Minute, WithSemaphorePrefix("quota"))
	if ok, err := local.Acquire(ctx, "worker"); err != nil || !ok {
		t.Fatalf("standalone client must not reject prefixed pathological key: ok=%v err=%v", ok, err)
	}
	if !mr.Exists("quota:a}b") {
		t.Fatalf("effective key quota:a}b must exist, keys=%v", mr.Keys())
	}
	if err := local.Release(ctx, "worker"); err != nil {
		t.Fatalf("Release: %v", err)
	}

	// 分片客户端：有效键 "quota:a}b" 与 owner 键异槽（本用例锚点），
	// 四个入口都要在发命令前拒绝。
	cluster := newUnreachableClusterClient(t)
	s := NewSemaphore(cluster, "a}b", 1, time.Minute, WithSemaphorePrefix("quota"))
	keys := s.semaphoreKeys()
	if redisslot.SameSlot(keys...) {
		t.Fatalf("premise broken: prefixed pathological keys unexpectedly share slot (%q, %q)", keys[0], keys[1])
	}
	if ok, err := s.Acquire(ctx, "worker"); ok || !errors.Is(err, ErrKeyNotClusterSafe) {
		t.Fatalf("Acquire: ok=%v err=%v, want ErrKeyNotClusterSafe", ok, err)
	}
	if ok, err := s.Renew(ctx, "worker"); ok || !errors.Is(err, ErrKeyNotClusterSafe) {
		t.Fatalf("Renew: ok=%v err=%v, want ErrKeyNotClusterSafe", ok, err)
	}
	if err := s.Release(ctx, "worker"); !errors.Is(err, ErrKeyNotClusterSafe) {
		t.Fatalf("Release: err=%v, want ErrKeyNotClusterSafe", err)
	}
	if n, err := s.Cleanup(ctx, 0); n != 0 || !errors.Is(err, ErrKeyNotClusterSafe) {
		t.Fatalf("Cleanup: n=%d err=%v, want ErrKeyNotClusterSafe", n, err)
	}

	_, err := s.Acquire(ctx, "worker")
	if err == nil {
		t.Fatal("Acquire must fail for cluster-unsafe effective key")
	}
	msg := err.Error()
	for _, want := range []string{`"quota:a}b"`, `"quota:a}b:owner"`, "带非空 tag 或不含 '}' 的 key"} {
		if !strings.Contains(msg, want) {
			t.Fatalf("error must carry effective key/owner and fix hint %q, got %q", want, msg)
		}
	}
}
