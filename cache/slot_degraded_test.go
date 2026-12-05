package cache

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/oekit/logx"
	"github.com/oekit/redisx/internal/redisslot"
	"github.com/redis/go-redis/v9"
)

// --- v0.18.0 深度审计 P1-1：不可镜像键的 Cluster 降级路径 ---

// newFakeClusterCache 用**不连接**的 *redis.ClusterClient 构造缓存实例：
// redisslot.IsSharded 只认客户端类型，不发命令，因此本地即可走「分片形态」
// 分支（P1-1 单测不需真实集群）。
func newFakeClusterCache(t *testing.T) *RedisCache[testUser] {
	t.Helper()
	cluster := redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{"127.0.0.1:1"}})
	t.Cleanup(func() { _ = cluster.Close() })
	return NewRedisCache[testUser](cluster, RedisConfig[testUser]{
		Prefix: "",
		TTL:    time.Minute,
		Logger: logx.Nop(),
	})
}

// TestGenerationMirrorable_ShapeTable 纯本地 slot 属性表：IsSharded 下
// 「可镜像 / 降级」分支选择逐形态钉死；同一形态与 redisslot.SameSlot 的
// 独立实算互相印证。非分片形态（miniredis client）一律可镜像，不降级。
func TestGenerationMirrorable_ShapeTable(t *testing.T) {
	clusterCache := newFakeClusterCache(t)
	plainClient, _ := newTestRedisClient(t)
	plainCache := NewRedisCache[testUser](plainClient, RedisConfig[testUser]{Logger: logx.Nop()})

	// Ring 也是分片形态（redisslot.IsSharded 保守判 true），同样必须降级。
	ring := redis.NewRing(&redis.RingOptions{Addrs: map[string]string{"s1": "127.0.0.1:1"}})
	t.Cleanup(func() { _ = ring.Close() })
	ringCache := NewRedisCache[testUser](ring, RedisConfig[testUser]{Logger: logx.Nop()})
	if ringCache.generationMirrorable("") {
		t.Fatal("Ring 形态下的不可镜像键也必须降级")
	}
	if !ringCache.generationMirrorable("svc:user:1") {
		t.Fatal("Ring 形态下的可镜像键不应降级")
	}

	tests := []struct {
		name string
		key  string
		want bool // 分片形态下可镜像（true）还是必须降级（false）
	}{
		{"空键", "", false},
		{"空 tag", "auth{}:u1", false},
		{"游离 '}'", "a}b", false},
		{"双空 tag", "x{}{y}", false},
		{"无 tag 常规键", "svc:user:1", true},
		{"不平衡 '{'（可镜像）", "a{b", true},
		{"非空 tag", "{tenant}:app:u1", true},
		{"非空 tag + 游离 '}'", "{tenant}:a}b", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := clusterCache.generationMirrorable(tc.key); got != tc.want {
				t.Fatalf("sharded generationMirrorable(%q) = %v, want %v", tc.key, got, tc.want)
			}
			// 与内部原语的独立实算互相印证：分支选择必须等于「两键同 slot」。
			if got := redisslot.SameSlot(tc.key, clusterCache.genKey(tc.key)); got != tc.want {
				t.Fatalf("SameSlot(%q, genKey) = %v, want %v（属性表前提破坏）", tc.key, got, tc.want)
			}
			if !plainCache.generationMirrorable(tc.key) {
				t.Fatalf("非分片形态不得降级: key=%q", tc.key)
			}
		})
	}
}

// warnCounter 统计 Warn 次数（每实例一次性告警断言用）。
type warnCounter struct {
	logx.Logger
	mu    sync.Mutex
	count int
}

func (w *warnCounter) Warn(msg string, keysAndValues ...any) {
	w.mu.Lock()
	w.count++
	w.mu.Unlock()
}

func (w *warnCounter) warns() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.count
}

// TestDegradedPaths_SingleKeyOnly 分片形态下不可镜像键的读写删全部走**单键**
// 命令：读单 GET（无快照脚本/MGET）、回填单键 SET、写单键 SET、删单键 DEL；
// 全程不产生多键脚本、不创建/触碰世代键，绝不跨 slot。降级告警每实例一次。
func TestDegradedPaths_SingleKeyOnly(t *testing.T) {
	client, mr := newTestRedisClient(t)
	rec := newRecordingClient(t, client)
	logger := &warnCounter{Logger: logx.Nop()}
	loads := 0
	c := NewRedisCache[testUser](rec, RedisConfig[testUser]{
		Prefix: "d:",
		TTL:    time.Minute,
		Logger: logger,
		Source: func(context.Context, string) (*testUser, error) {
			loads++
			return &testUser{Name: "loaded"}, nil
		},
	})
	// recordingClient 嵌入接口隐藏了底层具体类型，IsSharded 无法识别；白盒
	// 置位模拟 Cluster 形态（真实类型的判定由 ShapeTable 用例覆盖）。
	c.sharded = true

	ctx := context.Background()
	const bad = "auth{}:u1" // fullKey = "d:auth{}:u1"：含 '}' 且首 tag 为空 ⇒ 不可镜像
	fullBad := c.fullKey(bad)
	if c.generationMirrorable(fullBad) {
		t.Fatalf("测试前提破坏：%q 应为不可镜像键", fullBad)
	}

	// 读：单 GET（entry）+ 无守卫单键回填，无快照/回填脚本、无 MGET。
	got, err := c.GetOrLoad(ctx, bad)
	if err != nil || got == nil || got.Name != "loaded" {
		t.Fatalf("降级 GetOrLoad: got=%+v err=%v", got, err)
	}
	if loads != 1 {
		t.Fatalf("loads = %d, want 1", loads)
	}
	if n := rec.countGet(); n != 1 {
		t.Fatalf("降级读应只做 1 次单键 GET，got %d", n)
	}
	if n := rec.countMGet(); n != 0 {
		t.Fatalf("降级读不得用 MGET，got %d", n)
	}
	if calls := rec.calls(); len(calls) != 0 {
		t.Fatalf("降级读/回填不得产生任何脚本调用: %+v", calls)
	}
	if !mr.Exists(fullBad) {
		t.Fatal("降级回填未写入条目")
	}
	if mr.Exists(c.genKey(fullBad)) {
		t.Fatal("降级写不得创建世代键")
	}

	// 第二次读命中条目：仍只有单 GET。
	rec.reset()
	if _, loadErr := c.GetOrLoad(ctx, bad); loadErr != nil {
		t.Fatalf("second GetOrLoad: %v", loadErr)
	}
	if n := rec.countGet(); n != 1 {
		t.Fatalf("命中路径应只做 1 次 GET，got %d", n)
	}
	if calls := rec.calls(); len(calls) != 0 {
		t.Fatalf("命中路径不得产生脚本: %+v", calls)
	}

	// 写面：Set/SetWithTTL/SetRaw 全部单键 SET，不 bump 世代。
	rec.reset()
	if err = c.Set(ctx, bad, &testUser{Name: "set"}); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err = c.SetWithTTL(ctx, bad, &testUser{Name: "setttl"}, time.Minute); err != nil {
		t.Fatalf("SetWithTTL: %v", err)
	}
	if err = c.SetRaw(ctx, bad, []byte(`{"Name":"raw"}`), time.Minute); err != nil {
		t.Fatalf("SetRaw: %v", err)
	}
	if calls := rec.calls(); len(calls) != 0 {
		t.Fatalf("降级写不得产生脚本: %+v", calls)
	}
	if mr.Exists(c.genKey(fullBad)) {
		t.Fatal("降级写不得创建世代键")
	}

	// 删：单键 DEL，不产生「DEL+bump」脚本。
	rec.reset()
	if err = c.Del(ctx, bad); err != nil {
		t.Fatalf("Del: %v", err)
	}
	if calls := rec.calls(); len(calls) != 0 {
		t.Fatalf("降级删不得产生脚本: %+v", calls)
	}
	if mr.Exists(fullBad) {
		t.Fatal("降级 Del 未删除条目")
	}
	if mr.Exists(c.genKey(fullBad)) {
		t.Fatal("降级删不得创建世代键")
	}

	if w := logger.warns(); w != 1 {
		t.Fatalf("降级告警应为每实例一次（读/写/删多次触发），got %d", w)
	}
}

// TestDelBatch_DegradedKeysUseSingleKeyDel 混合批量：可镜像键保持「DEL +
// bump」脚本，不可镜像键在 Pipeline 内退化为单键 DEL——不产生任何跨 slot
// 双键脚本，也不为降级键创建世代键。
func TestDelBatch_DegradedKeysUseSingleKeyDel(t *testing.T) {
	client, mr := newTestRedisClient(t)
	rec := newRecordingClient(t, client)
	c := NewRedisCache[testUser](rec, RedisConfig[testUser]{Prefix: "d:", TTL: time.Minute, Logger: logx.Nop()})
	c.sharded = true
	ctx := context.Background()

	const good, bad = "ok", "a}b"
	if err := c.Set(ctx, good, &testUser{Name: "v"}); err != nil {
		t.Fatalf("Set good: %v", err)
	}
	if err := c.Set(ctx, bad, &testUser{Name: "v"}); err != nil {
		t.Fatalf("Set bad: %v", err)
	}
	rec.reset()

	if err := c.DelBatch(ctx, good, bad); err != nil {
		t.Fatalf("DelBatch: %v", err)
	}
	calls := rec.calls()
	if len(calls) != 1 {
		t.Fatalf("仅可镜像键应产生「DEL+bump」脚本，got %d 次: %+v", len(calls), calls)
	}
	assertDerivedPair(t, c, calls[0].keys)
	if calls[0].keys[0] != c.fullKey(good) {
		t.Fatalf("脚本条目键 = %q, want %q", calls[0].keys[0], c.fullKey(good))
	}
	if mr.Exists(c.fullKey(good)) {
		t.Fatal("可镜像键未删除")
	}
	if mr.Exists(c.fullKey(bad)) {
		t.Fatal("降级键未走单键 DEL 删除")
	}
	if !mr.Exists(c.genKey(c.fullKey(good))) {
		t.Fatal("可镜像键应留下世代痕迹")
	}
	if mr.Exists(c.genKey(c.fullKey(bad))) {
		t.Fatal("降级键不得创建世代键")
	}
}
