//go:build cluster

package ratelimit

// 真实 Redis Cluster 测试（build tag cluster）：两个限流器的脚本键布局在
// 真实 3 主集群上复核——
//
//   - PeriodLimit：单键脚本（keyPrefix:key），无同 slot 约束；
//   - TokenLimiter：双 key 脚本，"{keyPrefix}.tokens"/"{keyPrefix}.ts" 靠
//     hash-tag 同 slot（EVALSHA 按首 key 路由；两键同 slot 才不会被
//     服务端 CROSSSLOT 拒绝）。
//
// 运行：CLUSTER_ADDRS=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 \
//       GOWORK=off go test -tags=cluster ./ratelimit/ -count=1 -v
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

// requireClusterClean 断言操作成功；失败时把 CROSSSLOT/MOVED/ASK 单独点名。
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

// TestClusterPeriodLimit：固定窗口限流的单键脚本在真集群上走完三态
// （Allowed / HitQuota / OverQuota），且计数键 TTL 正常落地。
func TestClusterPeriodLimit(t *testing.T) {
	client := newClusterClient(t)
	ctx := context.Background()

	l := NewPeriodLimit(time.Minute, 3, client, "it")
	t.Cleanup(func() { _ = l.Close(ctx) })

	// 窗口配额 3：第 1/2 次 Allowed，第 3 次 HitQuota（current==limit），
	// 第 4 次 OverQuota（current>limit）。
	want := []int{Allowed, Allowed, HitQuota, OverQuota}
	for i, w := range want {
		got, err := l.Take(ctx, "user:1")
		requireClusterClean(t, "Take", err)
		if got != w {
			t.Fatalf("Take #%d = %d, want %d", i+1, got, w)
		}
	}

	// 计数键落在真实集群且带窗口 TTL（单键读复核）。
	if ttl, err := client.TTL(ctx, "it:user:1").Result(); err != nil || ttl <= 0 {
		t.Fatalf("period counter TTL = %v err=%v, want >0", ttl, err)
	}
}

// TestClusterTokenLimiter：双 key 令牌桶脚本按 hash-tag 同 slot 执行。
// 20 次连发（rate=10/s、burst=20）恒放行——即使跨秒回补，容量上限也保证
// 20 次请求不超；突发请求 n=21 > burst 必然拒绝；两个 key 均落盘。
func TestClusterTokenLimiter(t *testing.T) {
	client := newClusterClient(t)
	ctx := context.Background()

	l := NewTokenLimiter(10, 20, client, "it")
	t.Cleanup(func() { _ = l.Close(ctx) })

	// 脚本键布局前提：两 key 同 slot（脚本成功是运行期证明，这里先钉构造）。
	if !redisslot.SameSlot("{it}.tokens", "{it}.ts") {
		t.Fatalf("premise broken: {it}.tokens and {it}.ts must share slot")
	}

	for i := 0; i < 20; i++ {
		if !l.Allow(ctx) {
			t.Fatalf("Allow #%d = false, want true（burst=20 内）", i+1)
		}
	}
	// 单次请求超过桶容量：确定性拒绝（filled_tokens 封顶 capacity=20 < 21）。
	if l.AllowN(ctx, 21) {
		t.Fatal("AllowN(21) = true, want false（超过 burst=20）")
	}

	// 两 key 均写入（同一 EVAL 脚本内 setex），同 slot 才能一次 Exists 复核。
	if n, err := client.Exists(ctx, "{it}.tokens", "{it}.ts").Result(); err != nil || n != 2 {
		t.Fatalf("token bucket keys: exists=%d err=%v, want 2", n, err)
	}
	// 桶 TTL = 2*capacity/rate = 4s（两 key 同 TTL）。
	for _, k := range []string{"{it}.tokens", "{it}.ts"} {
		if ttl, err := client.TTL(ctx, k).Result(); err != nil || ttl <= 0 {
			t.Fatalf("%s TTL = %v err=%v, want >0", k, ttl, err)
		}
	}
}
