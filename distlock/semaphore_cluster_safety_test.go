package distlock

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// --- P1-1/P2-11：Semaphore 键形态的 Cluster slot 前置校验 ---
//
// 主 ZSET 与 owner 旁路 hash 由同一个多键 Lua 脚本访问，Cluster 要求两键
// 同 slot。空 tag "sem{}" 与含 '}' 无有效 tag 的 "a}b" 无法由
// semaphoreOwnerKey 构造出同 slot 键（Redis 对空 tag 回退整键哈希）——修复
// 前服务端直接 CROSSSLOT（未定义行为）；修复后在发命令前返回
// ErrKeyNotClusterSafe。单机/哨兵不受影响。

// newUnreachableClusterClient 返回指向不可达地址的 Cluster 客户端（不发起
// 真实连接）：用于证明「坏键在协议层之前就被拦下」，正常键只会得到连接
// 错误——不像 CROSSSLOT 那样依赖真实集群。
func newUnreachableClusterClient(t *testing.T) *redis.ClusterClient {
	t.Helper()
	c := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:       []string{"127.0.0.1:1"},
		DialTimeout: 50 * time.Millisecond,
		MaxRetries:  0,
	})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// TestSemaphoreOwnerKey_PathologicalKeysDivergeSlot 钉住坏键形态确实异槽
// （哨兵有效性锚点）：空 tag 与含 '}' 无 tag 的 key，其 owner 键槽位必须
// 不同——否则 Cluster 校验用例形同虚设。同时钉住 Redis 空 tag 回退整键的
// 槽位口径（"sem{}" 不得按 CRC16("")=0 计算）。
func TestSemaphoreOwnerKey_PathologicalKeysDivergeSlot(t *testing.T) {
	cases := []struct {
		key       string
		ownerWant string
	}{
		{"sem{}", "sem{}:owner"},
		{"a}b", "a}b:owner"},
		{"{}x", "{}x:owner"},
	}
	for _, tc := range cases {
		owner := semaphoreOwnerKey(tc.key)
		if owner != tc.ownerWant {
			t.Fatalf("semaphoreOwnerKey(%q) = %q, want %q", tc.key, owner, tc.ownerWant)
		}
		if got, want := clusterSlot(owner), clusterSlot(tc.key); got == want {
			t.Fatalf("premise broken: pathological key %q and owner key %q unexpectedly share slot %d", tc.key, owner, got)
		}
	}
	// 空 tag 必须回退整键哈希：若按空字符串算 CRC16，slot 会退化为 0。
	if got := clusterSlot("sem{}"); got == 0 {
		t.Fatal("clusterSlot must hash the whole key for an empty hash-tag (Redis fallback), got slot 0")
	}
}

// TestSemaphore_ClusterUnsafeKey_FailsFast Acquire/Renew/Release/Cleanup 四个
// 入口在 Cluster 客户端下都必须前置拒绝坏键（返回 ErrKeyNotClusterSafe，
// 绝不把 CROSSSLOT 留给服务端）；错误文案须含键形态提示与修法。
func TestSemaphore_ClusterUnsafeKey_FailsFast(t *testing.T) {
	c := newUnreachableClusterClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	for _, key := range []string{"sem{}", "a}b", "{}x"} {
		s := NewSemaphore(c, key, 1, time.Minute)

		if ok, err := s.Acquire(ctx, "a"); ok || !errors.Is(err, ErrKeyNotClusterSafe) {
			t.Fatalf("Acquire(%q): ok=%v err=%v, want ErrKeyNotClusterSafe", key, ok, err)
		}
		if ok, err := s.Renew(ctx, "a"); ok || !errors.Is(err, ErrKeyNotClusterSafe) {
			t.Fatalf("Renew(%q): ok=%v err=%v, want ErrKeyNotClusterSafe", key, ok, err)
		}
		if err := s.Release(ctx, "a"); !errors.Is(err, ErrKeyNotClusterSafe) {
			t.Fatalf("Release(%q): err=%v, want ErrKeyNotClusterSafe", key, err)
		}
		if n, err := s.Cleanup(ctx, 0); n != 0 || !errors.Is(err, ErrKeyNotClusterSafe) {
			t.Fatalf("Cleanup(%q): n=%d err=%v, want ErrKeyNotClusterSafe", key, n, err)
		}

		// 文案可操作：点明键形态与修法（带非空 tag 或不含 '}'）。
		_, err := s.Acquire(ctx, "a")
		if err == nil {
			t.Fatalf("Acquire(%q) must fail", key)
		}
		msg := err.Error()
		for _, want := range []string{"key 含 '}' 且无有效 {tag}", "带非空 tag 或不含 '}' 的 key"} {
			if !strings.Contains(msg, want) {
				t.Fatalf("cluster-unsafe error must contain %q, got %q", want, msg)
			}
		}
	}
}

// TestSemaphore_ClusterSafeKey_NotRejected 正常键形态（不含 '}' 或带非空
// tag）不得被前置校验误拦：Cluster 不可达时得到的是连接错误，而不是
// ErrKeyNotClusterSafe。
func TestSemaphore_ClusterSafeKey_NotRejected(t *testing.T) {
	c := newUnreachableClusterClient(t)

	for _, key := range []string{"sem:normal", "{app}:sem", "quota:{git-sync}", "a{b"} {
		s := NewSemaphore(c, key, 1, time.Minute)
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		_, err := s.Acquire(ctx, "a")
		cancel()
		if errors.Is(err, ErrKeyNotClusterSafe) {
			t.Fatalf("cluster-safe key %q must not be rejected as ErrKeyNotClusterSafe, got %v", key, err)
		}
		if err == nil {
			t.Fatalf("unreachable cluster should surface a connection/timeout error for %q, got nil", key)
		}
	}
}
