//go:build cluster

package distlock

// 真实 Redis Cluster 测试（build tag cluster）：v0.18.0 的 Semaphore 键形态
// 硬化（运行期同 slot 实算 + ErrKeyNotClusterSafe 前置拒绝）此前只有
// miniredis + 不可达群集客户端验证。本文件在真实 3 主集群上钉住：
//
//   - 普通键（无 '}' 或带非空 tag）的 ZSET + owner hash 双键脚本可执行；
//   - 病态键（"sem{}" / "a}b"）在发命令前返回 ErrKeyNotClusterSafe，
//     不产生 CROSSSLOT，也不误伤其它错误；
//   - Locker 的单键 SetNX/Unlock 路径在 Cluster 上正常（本就不受 slot 约束）。
//
// 运行：CLUSTER_ADDRS=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 \
//       GOWORK=off go test -tags=cluster ./distlock/ -count=1 -v
// 连接失败整组 Skip；每测试前对全部主节点 FlushDB。

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/oekit/redisx/internal/redisslot"
	"github.com/redis/go-redis/v9"
)

// defaultClusterAddrs 是三主节点测试集群的缺省种子地址。
const defaultClusterAddrs = "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"

// clusterTestLockPath 是全机互斥文件：`go test ./cache/ ./distlock/
// ./ratelimit/` 默认并行执行多个包的测试二进制，Cluster 只有 DB 0——不互斥
// 时另一包的 FlushDB 会清掉本用例的数据（真实集群上已复现）。锁覆盖
// FlushDB + 本测试全程。
const clusterTestLockPath = "redisx-realredis-cluster.lock"

// lockClusterTest 获取跨进程测试锁（O_EXCL 文件），t.Cleanup 释放；持有
// 进程崩溃留下的陈旧锁（mtime > 30s）会被清理后重试。
func lockClusterTest(t *testing.T) {
	t.Helper()
	path := filepath.Join(os.TempDir(), clusterTestLockPath)
	deadline := time.Now().Add(2 * time.Minute)
	for {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err == nil {
			_, _ = fmt.Fprintf(f, "pid=%d acquired=%s\n", os.Getpid(), time.Now().Format(time.RFC3339Nano))
			_ = f.Close()
			t.Cleanup(func() { _ = os.Remove(path) })
			return
		}
		if !errors.Is(err, fs.ErrExist) {
			t.Fatalf("cluster: 创建测试互斥锁 %s 失败: %v", path, err)
		}
		if fi, statErr := os.Stat(path); statErr == nil && time.Since(fi.ModTime()) > 30*time.Second {
			_ = os.Remove(path)
			continue
		}
		if time.Now().After(deadline) {
			t.Fatalf("cluster: 等待测试互斥锁 %s 超时（另一 cluster 测试进程可能挂起）", path)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// newClusterClient 连接真实 Redis Cluster，Ping 失败时 Skip；成功后取得
// 跨包测试锁并对全部主节点 FlushDB，锁持有到测试结束。
func newClusterClient(t *testing.T) *redis.ClusterClient {
	t.Helper()
	raw := os.Getenv("CLUSTER_ADDRS")
	if strings.TrimSpace(raw) == "" {
		raw = defaultClusterAddrs
	}
	var addrs []string
	for _, a := range strings.Split(raw, ",") {
		if a = strings.TrimSpace(a); a != "" {
			addrs = append(addrs, a)
		}
	}
	client := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs:        addrs,
		DialTimeout:  time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
		MaxRedirects: 3,
	})
	ctx := context.Background()
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		t.Skipf("cluster: 不可用（CLUSTER_ADDRS=%s）: %v", raw, err)
	}
	t.Cleanup(func() { _ = client.Close() })
	lockClusterTest(t)
	if err := client.ForEachMaster(ctx, func(ctx context.Context, c *redis.Client) error {
		return c.FlushDB(ctx).Err()
	}); err != nil {
		t.Fatalf("cluster: FlushDB 全部主节点失败: %v", err)
	}
	return client
}

// requireClusterClean 断言操作成功；失败时把 CROSSSLOT/MOVED/ASK 单独点名，
// 与 cache 包同名 helper 同口径（各包独立测试二进制，helper 不跨包共享）。
func requireClusterClean(t *testing.T, op string, err error) {
	t.Helper()
	if err == nil {
		return
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, "CROSSSLOT"):
		t.Fatalf("%s: CROSSSLOT 泄漏到业务错误: %v", op, err)
	case strings.Contains(msg, "MOVED") || strings.Contains(msg, "ASK "):
		t.Fatalf("%s: 集群重定向错误泄漏: %v", op, err)
	default:
		t.Fatalf("%s: unexpected error: %v", op, err)
	}
}

// TestClusterSemaphore_NormalKey：key "it:sem"（无 '}'），owner 键
// "{it:sem}:owner" 与之同 slot。Acquire/Renew/Release 三个多键脚本在真集群
// 上执行成功（脚本成功即证明 ZSET 与 owner hash 同 slot），并用单键命令
// 复核落点。
func TestClusterSemaphore_NormalKey(t *testing.T) {
	client := newClusterClient(t)
	ctx := context.Background()

	const key = "it:sem"
	const id1, id2, id3 = "it:node1:task1", "it:node1:task2", "it:node1:task3"
	s := NewSemaphore(client, key, 2, 30*time.Second)

	ownerKey := semaphoreOwnerKey(key)
	if ownerKey != "{it:sem}:owner" {
		t.Fatalf("semaphoreOwnerKey(%q) = %q, want %q", key, ownerKey, "{it:sem}:owner")
	}
	if !redisslot.SameSlot(key, ownerKey) {
		t.Fatalf("premise broken: %q slot=%d, owner %q slot=%d must share slot",
			key, redisslot.HashSlot(key), ownerKey, redisslot.HashSlot(ownerKey))
	}

	// max=2：前两个占槽成功，第三个被容量拒绝（同一脚本的 ZCARD 分支）。
	for i, id := range []string{id1, id2} {
		ok, err := s.Acquire(ctx, id)
		requireClusterClean(t, "Acquire", err)
		if !ok {
			t.Fatalf("Acquire(%q) [%d] = false, want true", id, i)
		}
	}
	if ok, err := s.Acquire(ctx, id3); err != nil || ok {
		requireClusterClean(t, "Acquire(over capacity)", err)
		t.Fatalf("Acquire over capacity = %v, want false", ok)
	}

	// owner hash 与 ZSET 均落到同一主节点（单键读复核，不引入多键约束）。
	if z, err := client.ZScore(ctx, key, id1).Result(); err != nil || z <= 0 {
		t.Fatalf("ZSET slot score = %v err=%v, want >0", z, err)
	}
	owner, err := client.HGet(ctx, ownerKey, id1).Result()
	requireClusterClean(t, "HGet(owner)", err)
	if owner == "" {
		t.Fatalf("owner hash field %q is empty", id1)
	}
	if pttl, perr := client.PTTL(ctx, ownerKey).Result(); perr != nil || pttl <= 0 {
		t.Fatalf("owner hash PTTL = %v err=%v, want >0", pttl, perr)
	}

	// Renew：token 校验 + score 顺延，双键脚本成功。
	ok, err := s.Renew(ctx, id1)
	requireClusterClean(t, "Renew", err)
	if !ok {
		t.Fatal("Renew = false, want true")
	}

	// Release：ZREM + HDEL 同脚本，两键清理干净。
	if err := s.Release(ctx, id1); err != nil {
		requireClusterClean(t, "Release", err)
	}
	if _, err := client.ZScore(ctx, key, id1).Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("ZScore after Release: err=%v, want redis.Nil", err)
	}
	if _, err := client.HGet(ctx, ownerKey, id1).Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("HGet after Release: err=%v, want redis.Nil", err)
	}

	// 释放后容量恢复：id3 应能占槽。
	if ok, err := s.Acquire(ctx, id3); err != nil || !ok {
		requireClusterClean(t, "Acquire after Release", err)
		t.Fatalf("Acquire after Release = %v, want true", ok)
	}
	if err := s.Release(ctx, id2); err != nil {
		requireClusterClean(t, "Release(id2)", err)
	}
	if err := s.Release(ctx, id3); err != nil {
		requireClusterClean(t, "Release(id3)", err)
	}
	// 两键同 slot，可一次 Exists 复核（空 ZSET/空 hash 均自动删除）。
	if n, err := client.Exists(ctx, key, ownerKey).Result(); err != nil || n != 0 {
		t.Fatalf("semaphore keys must be gone after all releases: exists=%d err=%v", n, err)
	}
}

// TestClusterSemaphore_PathologicalKeyRejected：空 tag "it:sem{}" 与游离 '}'
// "it:a}b" 无法构造与 owner 同 slot 的键。Cluster 客户端下 Acquire 必须在
// 发命令前返回 ErrKeyNotClusterSafe（不是 CROSSSLOT、不是连接错误），且
// Renew/Release/Cleanup 同一口径；普通键不被误拒。
func TestClusterSemaphore_PathologicalKeyRejected(t *testing.T) {
	client := newClusterClient(t)
	ctx := context.Background()
	const id = "it:node1:task1"

	for _, key := range []string{"it:sem{}", "it:a}b"} {
		ownerKey := semaphoreOwnerKey(key)
		if redisslot.SameSlot(key, ownerKey) {
			t.Fatalf("premise broken: pathological key %q and owner %q unexpectedly share slot", key, ownerKey)
		}
		s := NewSemaphore(client, key, 1, time.Minute)

		ok, err := s.Acquire(ctx, id)
		if ok {
			t.Fatalf("Acquire(%q) = true, want false", key)
		}
		if !errors.Is(err, ErrKeyNotClusterSafe) {
			t.Fatalf("Acquire(%q): err=%v, want ErrKeyNotClusterSafe", key, err)
		}
		// 不误报其它 Redis 错误：错误面不得出现 CROSSSLOT/MOVED/连接类文案。
		msg := err.Error()
		for _, leak := range []string{"CROSSSLOT", "MOVED", "ASK "} {
			if strings.Contains(msg, leak) {
				t.Fatalf("Acquire(%q) leaked Redis routing error %q: %v", key, leak, err)
			}
		}

		// 其它入口同口径前置拒绝。
		if _, err := s.Renew(ctx, id); !errors.Is(err, ErrKeyNotClusterSafe) {
			t.Fatalf("Renew(%q): err=%v, want ErrKeyNotClusterSafe", key, err)
		}
		if err := s.Release(ctx, id); !errors.Is(err, ErrKeyNotClusterSafe) {
			t.Fatalf("Release(%q): err=%v, want ErrKeyNotClusterSafe", key, err)
		}
		if n, err := s.Cleanup(ctx, 0); n != 0 || !errors.Is(err, ErrKeyNotClusterSafe) {
			t.Fatalf("Cleanup(%q): n=%d err=%v, want 0/ErrKeyNotClusterSafe", key, n, err)
		}

		// 前置拒绝意味着一条命令都没发：ZSET/owner 键均不存在。
		for _, k := range []string{key, ownerKey} {
			if n, err := client.Exists(ctx, k).Result(); err != nil || n != 0 {
				t.Fatalf("rejected key %q must not be written: exists=%d err=%v", k, n, err)
			}
		}
	}

	// 负对照：普通键不被误拒（真实集群上可正常占用/释放）。
	s := NewSemaphore(client, "it:sem-normal", 1, time.Minute)
	ok, err := s.Acquire(ctx, id)
	requireClusterClean(t, "Acquire(normal control)", err)
	if !ok {
		t.Fatal("normal key Acquire = false, want true（不得误判 ErrKeyNotClusterSafe）")
	}
	if err := s.Release(ctx, id); err != nil {
		requireClusterClean(t, "Release(normal control)", err)
	}
}

// TestClusterLocker_NormalKey：Locker 的单键 SetNX/Unlock 路径在真实
// Cluster 上工作（单键命令不受同 slot 约束，Locker 本就安全）。
func TestClusterLocker_NormalKey(t *testing.T) {
	client := newClusterClient(t)
	ctx := context.Background()

	const key = "it:lock-normal"
	const lockKey = "lock:it:lock-normal"
	l := NewRedisLocker(client)

	owner, err := l.TryLock(ctx, key, 30*time.Second)
	requireClusterClean(t, "TryLock", err)
	if owner == "" {
		t.Fatal("TryLock ownerID is empty")
	}
	// 锁值落在真实集群的锁键上（单键 GET 复核，无多键约束）。
	got, gerr := client.Get(ctx, lockKey).Result()
	requireClusterClean(t, "Get(lock key)", gerr)
	if got != owner {
		t.Fatalf("lock key value = %q, want ownerID %q", got, owner)
	}

	// 锁被占用时非阻塞失败。
	if _, terr := l.TryLock(ctx, key, 30*time.Second); !errors.Is(terr, ErrLockNotAcquired) {
		t.Fatalf("second TryLock: err=%v, want ErrLockNotAcquired", terr)
	}

	// 错误 ownerID 释放：脚本返回 0 → ErrLockNotHeld，锁不得被误删。
	if uerr := l.Unlock(ctx, key, "not-the-owner"); !errors.Is(uerr, ErrLockNotHeld) {
		t.Fatalf("Unlock(wrong owner): err=%v, want ErrLockNotHeld", uerr)
	}
	got, gerr = client.Get(ctx, lockKey).Result()
	requireClusterClean(t, "Get(lock key after wrong-owner unlock)", gerr)
	if got != owner {
		t.Fatalf("lock must survive wrong-owner unlock: value=%q, want %q", got, owner)
	}

	// 正确 ownerID 释放成功，键消失。
	requireClusterClean(t, "Unlock", l.Unlock(ctx, key, owner))
	if n, xerr := client.Exists(ctx, lockKey).Result(); xerr != nil || n != 0 {
		t.Fatalf("lock key must be gone after Unlock: exists=%d err=%v", n, xerr)
	}

	// 释放后可再次加锁（单键脚本的路由不依赖旧状态）。
	owner2, err := l.TryLock(ctx, key, 30*time.Second)
	requireClusterClean(t, "TryLock(again)", err)
	if owner2 == "" || owner2 == owner {
		t.Fatalf("second TryLock ownerID = %q, want a fresh non-empty token", owner2)
	}
	if err := l.Unlock(ctx, key, owner2); err != nil {
		requireClusterClean(t, "Unlock(again)", err)
	}
}
