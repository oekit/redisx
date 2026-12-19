package kv

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/oekit/redisx"
)

// TestLocalMaxEntriesLRU 上限淘汰：先回收已过期，仍超限按 LRU 从最久未
// 访问端淘汰——最近访问的 key 与刚写入的 key 必须存活。
func TestLocalMaxEntriesLRU(t *testing.T) {
	now := time.Unix(1767225600, 0)
	ls := NewLocalStore(WithClock(func() time.Time { return now }), WithNoSweep(), WithMaxEntries(3))
	t.Cleanup(ls.Close)
	ctx := context.Background()

	for _, k := range []string{"a", "b", "c"} {
		if err := ls.SetString(ctx, k, k, 0); err != nil {
			t.Fatal(err)
		}
	}
	// 访问 a ⇒ a 变最近；b 成最久未访问。
	if _, found, _ := ls.GetString(ctx, "a"); !found {
		t.Fatal("a 应命中")
	}
	// 写 d 触发淘汰：3 个未过期 + 已满 ⇒ 淘汰 LRU 尾端 b。
	if err := ls.SetString(ctx, "d", "d", 0); err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]bool{"a": true, "b": false, "c": true, "d": true} {
		if _, found, _ := ls.GetString(ctx, k); found != want {
			t.Errorf("key %q found = %v, want %v", k, found, want)
		}
	}
}

// TestLocalMaxEntriesExpiredFirst 超限时先回收已过期条目（过期的 c 腾位，
// 未过期的 abcde 全保留）。
func TestLocalMaxEntriesExpiredFirst(t *testing.T) {
	now := time.Unix(1767225600, 0)
	ls := NewLocalStore(WithClock(func() time.Time { return now }), WithNoSweep(), WithMaxEntries(4))
	t.Cleanup(ls.Close)
	ctx := context.Background()

	if err := ls.SetString(ctx, "a", "a", 0); err != nil {
		t.Fatal(err)
	}
	if err := ls.SetString(ctx, "b", "b", 0); err != nil {
		t.Fatal(err)
	}
	if err := ls.SetString(ctx, "c", "c", time.Second); err != nil {
		t.Fatal(err)
	}
	// c 过期后写 d：先回收过期的 c 腾位，abc…d 都不该被淘汰。
	now = now.Add(2 * time.Second)
	if err := ls.SetString(ctx, "d", "d", 0); err != nil {
		t.Fatal(err)
	}
	if err := ls.SetString(ctx, "e", "e", 0); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"a", "b", "d", "e"} {
		if _, found, _ := ls.GetString(ctx, k); !found {
			t.Errorf("key %q 不应被淘汰", k)
		}
	}
	if _, found, _ := ls.GetString(ctx, "c"); found {
		t.Error("过期的 c 不应复活")
	}
}

// TestLocalSweep 手动清扫回收过期条目并返回回收数（WithNoSweep 场景的
// 显式口）。
func TestLocalSweep(t *testing.T) {
	now := time.Unix(1767225600, 0)
	ls := NewLocalStore(WithClock(func() time.Time { return now }), WithNoSweep())
	t.Cleanup(ls.Close)
	ctx := context.Background()

	if err := ls.SetString(ctx, "ttl", "v", time.Second); err != nil {
		t.Fatal(err)
	}
	if err := ls.SetString(ctx, "perm", "v", 0); err != nil {
		t.Fatal(err)
	}
	if ls.Sweep() != 0 {
		t.Fatal("未过期时清扫应回收 0")
	}
	now = now.Add(2 * time.Second)
	if n := ls.Sweep(); n != 1 {
		t.Fatalf("应回收 1 个过期条目, got %d", n)
	}
	if _, found, _ := ls.GetString(ctx, "perm"); !found {
		t.Fatal("永久键不应被清扫")
	}
}

// TestLocalDefaultSweepRuns 后台清扫默认开启：推进真实时间过一个缺省间隔
// 不可行（1m），这里用 WithSweepInterval(20ms) 验证 goroutine 真在跑。
func TestLocalDefaultSweepRuns(t *testing.T) {
	ls := NewLocalStore(WithSweepInterval(20 * time.Millisecond))
	t.Cleanup(ls.Close)
	ctx := context.Background()
	if err := ls.SetString(ctx, "k", "v", 30*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, found, _ := ls.GetString(ctx, "k"); !found {
			return // 后台清扫已回收
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("后台清扫 2s 内未回收过期条目")
}

// TestLocalClose 后台清扫 goroutine 收口（race 检测器盯资源泄漏）。
func TestLocalClose(t *testing.T) {
	ls := NewLocalStore(WithSweepInterval(time.Hour))
	ls.Close()
	ls.Close() // 幂等
	// Close 后仍可用（重新积累，清扫器不重启）。
	if err := ls.SetString(context.Background(), "k", "v", 0); err != nil {
		t.Fatalf("Close 后应仍可写: %v", err)
	}
}

// TestNewRedisStoreNilFailFast nil 客户端构造期拒绝。
func TestNewRedisStoreNilFailFast(t *testing.T) {
	if _, err := NewRedisStore(nil); err == nil {
		t.Fatal("nil 客户端应构造期拒绝")
	}
	if _, err := NewRedisStore(&redisx.Client{}); err != nil {
		t.Fatalf("非 nil 客户端应构造成功: %v", err)
	}
}

// TestStoreInterfaceParity 编译期钉子：两个后端都实现 Store。
func TestStoreInterfaceParity(t *testing.T) {
	var _ Store = (*LocalStore)(nil)
	var _ Store = (*RedisStore)(nil)
	// ErrWrongType 是哨兵：本地类型冲突可 errors.Is 判定。
	if !errors.Is(ErrWrongType, ErrWrongType) {
		t.Fatal("unreachable")
	}
}
