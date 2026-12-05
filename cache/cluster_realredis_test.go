//go:build cluster

package cache

// 真实 Redis Cluster 测试（build tag cluster）：v0.18.0 的 Cluster 安全修复
// （运行期 slot 校验 / 不可镜像键降级 / 守卫脚本）此前只有 miniredis 单机与
// 属性测试，本文件把「同 slot 多键脚本、不可镜像键降级、CROSSSLOT 边界」
// 钉在真实 3 主集群上。
//
// 运行：CLUSTER_ADDRS=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 \
//       GOWORK=off go test -tags=cluster ./cache/ -count=1 -v
// CLUSTER_ADDRS 缺省 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003；
// 连接失败整组 Skip（无集群的环境仍是绿）。每测试前对全部主节点 FlushDB。
//
// 核心不变量：守卫/降级路径绝不把跨 slot 命令发给服务端——任何 CROSSSLOT/
// MOVED 出现在业务错误里都是回归。回填错误只进 logger（best-effort 契约），
// 因此用例用 captureLogger 断言内部零 Error 事件，并用后续 Get 证明回填
// 真的落到了集群。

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

	"github.com/oekit/logx"
	"github.com/oekit/redisx/internal/redisslot"
	"github.com/redis/go-redis/v9"
)

// defaultClusterAddrs 是三主节点测试集群的缺省种子地址（docker 容器
// redisx-cluster，host 端口 7001/7002/7003）。
const defaultClusterAddrs = "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"

// clusterTestLockPath 是全机互斥文件：`go test ./cache/ ./distlock/
// ./ratelimit/` 默认并行执行多个包的测试二进制，而 Redis Cluster 只有
// DB 0——三份 FlushDB 会互相清空对方用例的数据（真实集群上已复现：Set 后
// Get 被另一包的 FlushDB 清成 nil）。FlushDB + 本测试全程持有该锁，把
// 「同一真实集群上的 cluster 用例」串行化。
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
			// 陈旧锁：正常 cluster 用例 < 1s，持有者大概率已被杀（go test
			// -timeout / Ctrl-C）；清理后重试。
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
// 跨包测试锁并对全部主节点 FlushDB（Cluster 无 DB 隔离），锁持有到测试结束。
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

// requireClusterClean 断言操作成功；失败时把路由类错误（CROSSSLOT/MOVED/
// ASK）单独点名——本文件的用例全部以「错误面零路由泄漏」为不变量。
func requireClusterClean(t *testing.T, op string, err error) {
	t.Helper()
	if err == nil {
		return
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, "CROSSSLOT"):
		t.Fatalf("%s: CROSSSLOT 泄漏到业务错误（同 slot 判据失效）: %v", op, err)
	case strings.Contains(msg, "MOVED") || strings.Contains(msg, "ASK "):
		t.Fatalf("%s: 集群重定向错误泄漏（ClusterClient 未完成路由）: %v", op, err)
	default:
		t.Fatalf("%s: unexpected error: %v", op, err)
	}
}

// countCaptureLevel 统计 captureLogger 记录的指定级别事件数（cache 包测试
// 共享类型见 logger_test.go）。
func countCaptureLevel(lg *captureLogger, level string) int {
	lg.mu.Lock()
	defer lg.mu.Unlock()
	n := 0
	for _, e := range lg.events {
		if e.level == level {
			n++
		}
	}
	return n
}

// TestClusterCache_TaggedKey_GuardOn：带非空 hash-tag 的 Prefix 走守卫路径
// （SET/DEL 与 gen bump 同一双键脚本、GetOrLoad 同 slot 双键快照）。真集群
// 上脚本成功即证明条目键与世代键同 slot；再用后续 Get 证明回填真的落盘。
func TestClusterCache_TaggedKey_GuardOn(t *testing.T) {
	client := newClusterClient(t)
	ctx := context.Background()

	lg := newCaptureLogger()
	loads := 0
	c := NewRedisCache[testUser](client, RedisConfig[testUser]{
		Prefix: "{it}:",
		TTL:    time.Minute,
		Logger: lg,
		Source: func(context.Context, string) (*testUser, error) {
			loads++
			return &testUser{ID: 7, Name: "loaded"}, nil
		},
	})

	fullKey := c.fullKey("user:1")
	if fullKey != "{it}:user:1" {
		t.Fatalf("fullKey = %q, want %q", fullKey, "{it}:user:1")
	}
	// 白盒前提：该键必须走守卫路径（可镜像），否则本用例测不到脚本路径。
	if !c.generationMirrorable(fullKey) {
		t.Fatalf("tagged key %q must be mirrorable", fullKey)
	}
	if !redisslot.SameSlot(fullKey, c.genKey(fullKey)) {
		t.Fatalf("tagged key %q slot=%d, gen %q slot=%d: must share slot",
			fullKey, redisslot.HashSlot(fullKey), c.genKey(fullKey), redisslot.HashSlot(c.genKey(fullKey)))
	}

	// Set → Get 命中：Set 的双键脚本在真集群同 slot 执行成功。
	if err := c.Set(ctx, "user:1", &testUser{ID: 1, Name: "alice"}); err != nil {
		requireClusterClean(t, "Set", err)
	}
	if n, err := client.Exists(ctx, fullKey, c.genKey(fullKey)).Result(); err != nil || n != 2 {
		t.Fatalf("Set must write entry+generation on cluster: exists=%d err=%v", n, err)
	}
	got, err := c.Get(ctx, "user:1")
	requireClusterClean(t, "Get", err)
	if got == nil || got.ID != 1 || got.Name != "alice" {
		t.Fatalf("Get after Set = %+v, want alice", got)
	}
	// MGET 类批量读（Cluster 下按 key 路由的单键 GET 管道）。
	batch, err := c.MGet(ctx, "user:1", "missing")
	requireClusterClean(t, "MGet", err)
	if batch["user:1"] == nil || batch["user:1"].Name != "alice" {
		t.Fatalf("MGet[user:1] = %+v, want alice", batch["user:1"])
	}

	// Del → Get miss：DEL 与 gen bump 同一脚本成功。
	requireClusterClean(t, "Del", c.Del(ctx, "user:1"))
	got, err = c.Get(ctx, "user:1")
	requireClusterClean(t, "Get after Del", err)
	if got != nil {
		t.Fatalf("Get after Del = %+v, want nil", got)
	}

	// GetOrLoad miss → Source → 守卫回填落盘（后续 Get 命中且不再回源）。
	got, err = c.GetOrLoad(ctx, "user:1")
	requireClusterClean(t, "GetOrLoad", err)
	if got == nil || got.Name != "loaded" || loads != 1 {
		t.Fatalf("GetOrLoad = %+v loads=%d, want loaded/1", got, loads)
	}
	if got, err = c.Get(ctx, "user:1"); err != nil || got == nil || got.Name != "loaded" {
		t.Fatalf("guarded backfill must persist on cluster: got=%+v err=%v", got, err)
	}
	if loads != 1 {
		t.Fatalf("Get must not call Source, loads=%d", loads)
	}

	// Del → GetOrLoad 重新回源（世代 token 换了，回填仍须成功）。
	requireClusterClean(t, "Del(2)", c.Del(ctx, "user:1"))
	if got, err = c.GetOrLoad(ctx, "user:1"); err != nil || got == nil || loads != 2 {
		t.Fatalf("GetOrLoad after Del = %+v loads=%d err=%v, want reload/2", got, loads, err)
	}

	// DelBatch 非事务 Pipeline：两个同 tag 键各自双键脚本，Cluster 按 slot 路由。
	if err := c.Set(ctx, "batch:1", &testUser{ID: 11, Name: "b1"}); err != nil {
		requireClusterClean(t, "Set(batch:1)", err)
	}
	if err := c.Set(ctx, "batch:2", &testUser{ID: 12, Name: "b2"}); err != nil {
		requireClusterClean(t, "Set(batch:2)", err)
	}
	if err := c.DelBatch(ctx, "batch:1", "batch:2"); err != nil {
		requireClusterClean(t, "DelBatch", err)
	}
	if n, err := client.Exists(ctx, c.fullKey("batch:1"), c.fullKey("batch:2")).Result(); err != nil || n != 0 {
		t.Fatalf("DelBatch must delete both keys: exists=%d err=%v", n, err)
	}

	// 回填/写路径的脚本失败只进 logger：真集群上不得有任何 Error 事件
	// （CROSSSLOT 若发生会被 best-effort 回填吞成一条 Error，后续 Get 未必
	// 立刻暴露，这里是更直接的断言）。
	if n := countCaptureLevel(lg, "error"); n != 0 {
		t.Fatalf("internal error logs on tagged-key path = %d, want 0（检查回填脚本 slot 安全）", n)
	}
}

// TestClusterCache_UntaggedKey_GuardOn：无 hash-tag 的 Prefix 同样可镜像——
// gen:{<fullKey>} 把整键做成 tag，条目键与世代键同 slot，守卫路径照常生效。
func TestClusterCache_UntaggedKey_GuardOn(t *testing.T) {
	client := newClusterClient(t)
	ctx := context.Background()

	lg := newCaptureLogger()
	loads := 0
	c := NewRedisCache[testUser](client, RedisConfig[testUser]{
		Prefix: "it:",
		TTL:    time.Minute,
		Logger: lg,
		Source: func(context.Context, string) (*testUser, error) {
			loads++
			return &testUser{ID: 8, Name: "untagged-loaded"}, nil
		},
	})

	fullKey := c.fullKey("user:1")
	if fullKey != "it:user:1" {
		t.Fatalf("fullKey = %q, want %q", fullKey, "it:user:1")
	}
	if !c.generationMirrorable(fullKey) {
		t.Fatalf("untagged key %q must be mirrorable", fullKey)
	}
	if !redisslot.SameSlot(fullKey, c.genKey(fullKey)) {
		t.Fatalf("untagged key %q slot=%d, gen %q slot=%d: must share slot",
			fullKey, redisslot.HashSlot(fullKey), c.genKey(fullKey), redisslot.HashSlot(c.genKey(fullKey)))
	}

	// Set → Get。
	if err := c.Set(ctx, "user:1", &testUser{ID: 2, Name: "bob"}); err != nil {
		requireClusterClean(t, "Set", err)
	}
	if n, err := client.Exists(ctx, fullKey, c.genKey(fullKey)).Result(); err != nil || n != 2 {
		t.Fatalf("Set must write entry+generation: exists=%d err=%v", n, err)
	}
	got, err := c.Get(ctx, "user:1")
	requireClusterClean(t, "Get", err)
	if got == nil || got.Name != "bob" {
		t.Fatalf("Get after Set = %+v, want bob", got)
	}

	// Del → GetOrLoad 回填 → 再来一轮（重新回源）。
	requireClusterClean(t, "Del", c.Del(ctx, "user:1"))
	if got, err = c.GetOrLoad(ctx, "user:1"); err != nil || got == nil || got.Name != "untagged-loaded" || loads != 1 {
		t.Fatalf("GetOrLoad = %+v loads=%d err=%v, want untagged-loaded/1", got, loads, err)
	}
	if got, err = c.Get(ctx, "user:1"); err != nil || got == nil || got.Name != "untagged-loaded" {
		t.Fatalf("guarded backfill must persist: got=%+v err=%v", got, err)
	}
	requireClusterClean(t, "Del(2)", c.Del(ctx, "user:1"))
	if got, err = c.GetOrLoad(ctx, "user:1"); err != nil || got == nil || loads != 2 {
		t.Fatalf("GetOrLoad after Del = %+v loads=%d err=%v, want reload/2", got, loads, err)
	}

	// DelBatch 跨 slot：无 tag 的 it:a / it:b 落在不同主节点，非事务 Pipeline
	// 必须按 slot 分组（而不是被客户端/服务端整体 CROSSSLOT 拒绝）。
	if err := c.Set(ctx, "a", &testUser{ID: 21, Name: "a"}); err != nil {
		requireClusterClean(t, "Set(a)", err)
	}
	if err := c.Set(ctx, "b", &testUser{ID: 22, Name: "b"}); err != nil {
		requireClusterClean(t, "Set(b)", err)
	}
	if redisslot.SameSlot(c.fullKey("a"), c.fullKey("b")) {
		t.Fatalf("premise broken: it:a and it:b unexpectedly share slot %d", redisslot.HashSlot(c.fullKey("a")))
	}
	if err := c.DelBatch(ctx, "a", "b"); err != nil {
		requireClusterClean(t, "DelBatch(cross-slot)", err)
	}
	// 逐键复核：多键 EXISTS 跨 slot 本身会被服务端 CROSSSLOT（那是验证命令
	// 的约束，不是 DelBatch 的业务错误）。
	for _, k := range []string{c.fullKey("a"), c.fullKey("b")} {
		if n, err := client.Exists(ctx, k).Result(); err != nil || n != 0 {
			t.Fatalf("cross-slot DelBatch must delete %q: exists=%d err=%v", k, n, err)
		}
	}

	if n := countCaptureLevel(lg, "error"); n != 0 {
		t.Fatalf("internal error logs on untagged-key path = %d, want 0", n)
	}
}

// TestClusterCache_PathologicalKey_Degrades：Prefix "auth{}:" 产生不可镜像
// 键（空 tag，任何包装都无法与世代键同 slot）。Set/Get/GetOrLoad 必须成功
// （降级为无守卫单键路径）且不触达世代键；另用原生 Cluster 客户端直接
// Eval 双键证明服务端确实会报 CROSSSLOT（降级必要性的运行期证据）。
func TestClusterCache_PathologicalKey_Degrades(t *testing.T) {
	client := newClusterClient(t)
	ctx := context.Background()

	lg := newCaptureLogger()
	loads := 0
	c := NewRedisCache[testUser](client, RedisConfig[testUser]{
		Prefix: "auth{}:",
		TTL:    time.Minute,
		Logger: lg,
		Source: func(context.Context, string) (*testUser, error) {
			loads++
			return &testUser{ID: 9, Name: "degraded-loaded"}, nil
		},
	})

	fullKey := c.fullKey("user:1")
	if fullKey != "auth{}:user:1" {
		t.Fatalf("fullKey = %q, want %q", fullKey, "auth{}:user:1")
	}
	// 白盒前提：结构判据必须判为不可镜像。
	if c.generationMirrorable(fullKey) {
		t.Fatalf("pathological key %q must not be mirrorable", fullKey)
	}
	genKey := c.genKey(fullKey)
	if redisslot.SameSlot(fullKey, genKey) {
		t.Fatalf("premise broken: %q and %q unexpectedly share slot", fullKey, genKey)
	}

	// 运行期证据：服务端对这两个键的跨 slot 双键脚本返回 CROSSSLOT。
	evalErr := client.Eval(ctx, "return 1", []string{fullKey, genKey}).Err()
	if evalErr == nil {
		t.Fatalf("premise broken: cross-slot Eval (%q, %q) unexpectedly succeeded", fullKey, genKey)
	}
	if !strings.Contains(evalErr.Error(), "CROSSSLOT") {
		t.Fatalf("raw cross-slot Eval: want CROSSSLOT, got %v", evalErr)
	}

	// 降级路径：Set/Get/Del/GetOrLoad 全部成功，且绝不触碰世代键。
	if err := c.Set(ctx, "user:1", &testUser{ID: 3, Name: "carol"}); err != nil {
		requireClusterClean(t, "Set(pathological)", err)
	}
	if n, xerr := client.Exists(ctx, fullKey).Result(); xerr != nil || n != 1 {
		t.Fatalf("degraded Set must write entry: exists=%d err=%v", n, xerr)
	}
	if n, xerr := client.Exists(ctx, genKey).Result(); xerr != nil || n != 0 {
		t.Fatalf("degraded Set must not write generation key %q: exists=%d err=%v", genKey, n, xerr)
	}
	got, err := c.Get(ctx, "user:1")
	requireClusterClean(t, "Get(pathological)", err)
	if got == nil || got.Name != "carol" {
		t.Fatalf("Get after degraded Set = %+v, want carol", got)
	}
	requireClusterClean(t, "Del(pathological)", c.Del(ctx, "user:1"))
	if got, err = c.Get(ctx, "user:1"); err != nil || got != nil {
		t.Fatalf("Get after degraded Del = %+v err=%v, want nil", got, err)
	}

	// GetOrLoad：降级单键 GET miss → Source → 无守卫 SET 回填（落盘）。
	got, err = c.GetOrLoad(ctx, "user:1")
	requireClusterClean(t, "GetOrLoad(pathological)", err)
	if got == nil || got.Name != "degraded-loaded" || loads != 1 {
		t.Fatalf("GetOrLoad = %+v loads=%d, want degraded-loaded/1", got, loads)
	}
	if got, err = c.Get(ctx, "user:1"); err != nil || got == nil || got.Name != "degraded-loaded" {
		t.Fatalf("degraded backfill must persist: got=%+v err=%v", got, err)
	}
	if n, xerr := client.Exists(ctx, genKey).Result(); xerr != nil || n != 0 {
		t.Fatalf("degraded backfill must not write generation key: exists=%d err=%v", n, xerr)
	}

	// Del → GetOrLoad 重新回源（降级路径的 miss 判定同样有效）。
	requireClusterClean(t, "Del(2)", c.Del(ctx, "user:1"))
	if got, err = c.GetOrLoad(ctx, "user:1"); err != nil || got == nil || loads != 2 {
		t.Fatalf("GetOrLoad after Del = %+v loads=%d err=%v, want reload/2", got, loads, err)
	}

	// 降级是静默的守卫失效：实例级一次性 Warn 必须出现；内部 Error（尤其
	// 被 best-effort 吞掉的 CROSSSLOT 回填）必须为 0。
	if n := countCaptureLevel(lg, "warn"); n != 1 {
		t.Fatalf("degradation warn count = %d, want exactly 1（每实例一次）", n)
	}
	if n := countCaptureLevel(lg, "error"); n != 0 {
		t.Fatalf("internal error logs on degraded path = %d, want 0（降级仍不得发跨 slot 命令）", n)
	}
}

// TestClusterCache_LegacyGenKeyCrossSlot 钉扎 v0.18 的 generationMirrorable
// 判据与旧 gen 形态的关系：
//
//   - 带 tag 的条目键：v0.16 旧形态 gen:{<fullKey>} 的 tag 是内层 "{tag"，
//     与条目键的 tag 不同 slot（旧代码在 Cluster 上必 CROSSSLOT）；v0.18
//     新形态 gen:{<tag>}:<fullKey> 同 slot，判据 true（走守卫）；
//   - auth{} 形态（不可镜像）：新旧形态相同且跨 slot，判据 false（走降级）。
//
// 判据用 redisslot.SameSlot 直接实算（包内白盒，不依赖内部字段）；跨 slot
// 结论另由真集群的双键 Eval 返回 CROSSSLOT 交叉验证。
func TestClusterCache_LegacyGenKeyCrossSlot(t *testing.T) {
	client := newClusterClient(t)
	ctx := context.Background()

	// 带非空 tag：旧形态跨 slot，新形态同 slot。
	tagged := NewRedisCache[testUser](client, RedisConfig[testUser]{
		Prefix: "{it}:",
		TTL:    time.Minute,
		Logger: logx.Nop(),
	})
	taggedKey := tagged.fullKey("user:1")
	legacyTaggedGen := "gen:{" + taggedKey + "}" // v0.16 旧形态
	if redisslot.SameSlot(taggedKey, legacyTaggedGen) {
		t.Fatalf("premise broken: legacy gen %q must be cross-slot with %q", legacyTaggedGen, taggedKey)
	}
	if !redisslot.SameSlot(taggedKey, tagged.genKey(taggedKey)) {
		t.Fatalf("v0.18 gen %q must share slot with %q", tagged.genKey(taggedKey), taggedKey)
	}
	if !tagged.generationMirrorable(taggedKey) {
		t.Fatalf("tagged key %q must be mirrorable (v0.18 gen form)", taggedKey)
	}
	// 旧代码会发出的双键 Eval 在真集群上确实 CROSSSLOT。
	if err := client.Eval(ctx, "return 1", []string{taggedKey, legacyTaggedGen}).Err(); err == nil ||
		!strings.Contains(err.Error(), "CROSSSLOT") {
		t.Fatalf("legacy tagged gen keys must CROSSSLOT on real cluster, got %v", err)
	}

	// auth{} 形态：旧形态 == 当前 genKey，跨 slot，判据必须 false（降级）。
	degraded := NewRedisCache[testUser](client, RedisConfig[testUser]{
		Prefix: "auth{}:",
		TTL:    time.Minute,
		Logger: logx.Nop(),
	})
	degradedKey := degraded.fullKey("user:1")
	legacyDegradedGen := "gen:{" + degradedKey + "}"
	if degraded.genKey(degradedKey) != legacyDegradedGen {
		t.Fatalf("untagged genKey = %q, want legacy form %q", degraded.genKey(degradedKey), legacyDegradedGen)
	}
	if redisslot.SameSlot(degradedKey, legacyDegradedGen) {
		t.Fatalf("premise broken: %q and %q unexpectedly share slot", degradedKey, legacyDegradedGen)
	}
	if degraded.generationMirrorable(degradedKey) {
		t.Fatalf("auth{} key %q must be judged non-mirrorable", degradedKey)
	}
	if err := client.Eval(ctx, "return 1", []string{degradedKey, legacyDegradedGen}).Err(); err == nil ||
		!strings.Contains(err.Error(), "CROSSSLOT") {
		t.Fatalf("legacy degraded gen keys must CROSSSLOT on real cluster, got %v", err)
	}

	// 手工模拟旧版写入（entry + 旧 gen 各单键 SET）：v0.18 读者走降级单键
	// GET 命中旧值，不得因为旁边存在一个异槽的旧 gen 键而发多键命令。
	if err := client.Set(ctx, degradedKey, `{"ID":1,"Name":"legacy"}`, time.Minute).Err(); err != nil {
		requireClusterClean(t, "seed legacy entry", err)
	}
	if err := client.Set(ctx, legacyDegradedGen, "42", time.Minute).Err(); err != nil {
		requireClusterClean(t, "seed legacy gen", err)
	}
	loads := 0
	degraded.cfg.Source = func(context.Context, string) (*testUser, error) {
		loads++
		return &testUser{ID: 99, Name: "must-not-load"}, nil
	}
	got, err := degraded.Get(ctx, "user:1")
	requireClusterClean(t, "Get(legacy entry)", err)
	if got == nil || got.Name != "legacy" {
		t.Fatalf("Get legacy entry = %+v, want legacy", got)
	}
	if got, err = degraded.GetOrLoad(ctx, "user:1"); err != nil || got == nil || got.Name != "legacy" {
		t.Fatalf("GetOrLoad legacy entry = %+v err=%v, want legacy hit", got, err)
	}
	if loads != 0 {
		t.Fatalf("legacy entry hit must not call Source, loads=%d", loads)
	}
}
