package cache

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// --- data#357 回归：写后失效 vs 在途回源（确定性交错，Source 钩子内做失效） ---

// TestGetOrLoad_BackfillSkippedAfterDel：读者 miss 后 Source 执行期间并发
// Del（写后失效；此刻键本就不在，修复前 DEL 是 no-op、旧值穿越失效存活整个
// 回填 TTL）。修后：Source 产物照常返回调用方（回填 best-effort 不改返回
// 契约），但缓存里**不得**出现旧值——下一次读必须重新回源拿新值。
func TestGetOrLoad_BackfillSkippedAfterDel(t *testing.T) {
	client, _ := newTestRedisClient(t)
	loads := atomic.Int32{}
	var cfg RedisConfig[testUser]
	cfg.Prefix = "race:"
	cfg.TTL = time.Hour
	cfg.Serializer = defaultSerializer[testUser]
	cfg.Deserializer = defaultDeserializer[testUser]
	var cc *RedisCache[testUser]
	cfg.Source = func(_ context.Context, key string) (*testUser, error) {
		if loads.Add(1) == 1 {
			// 竞态交错点：Source 执行中「另一个实例」完成写后失效
			// （并发实例跑同一份守卫代码 → 走 c.Del，bump 代数）
			if err := cc.Del(context.Background(), "k"); err != nil {
				t.Fatalf("concurrent del: %v", err)
			}
		}
		return &testUser{Name: "stale-v0"}, nil
	}
	c := NewRedisCache(client, cfg)
	cc = c

	ctx := context.Background()
	v, err := c.GetOrLoad(ctx, "k")
	if err != nil || v == nil {
		t.Fatalf("first GetOrLoad: v=%v err=%v", v, err)
	}
	if loads.Load() != 1 {
		t.Fatalf("loads=%d", loads.Load())
	}
	// 关键断言：旧值不得进缓存——下一次读必须重新回源（loads=2），
	// 若命中缓存（loads 不变）即竞态复现。
	if _, err := c.GetOrLoad(ctx, "k"); err != nil {
		t.Fatalf("second GetOrLoad: %v", err)
	}
	if got := loads.Load(); got != 2 {
		t.Fatalf("旧值穿越写后失效存活（第二次读命中缓存，loads=%d want 2）——data#357 竞态复现", got)
	}
}

// TestGetOrLoad_BackfillSkippedAfterSet：Source 期间显式 Set 新值（覆盖写）
// 同样推进世代——在途回源的旧值不得覆盖新写入。
func TestGetOrLoad_BackfillSkippedAfterSet(t *testing.T) {
	client, _ := newTestRedisClient(t)
	var cfg RedisConfig[testUser]
	cfg.Prefix = "race:"
	cfg.TTL = time.Hour
	cfg.Serializer = defaultSerializer[testUser]
	cfg.Deserializer = defaultDeserializer[testUser]
	var cc *RedisCache[testUser]
	cfg.Source = func(_ context.Context, key string) (*testUser, error) {
		// 并发实例显式写新值（走 c.Set，bump 代数）
		if err := cc.Set(context.Background(), "k", &testUser{Name: "fresh-v1"}); err != nil {
			t.Fatalf("concurrent set: %v", err)
		}
		return &testUser{Name: "stale-v0"}, nil
	}
	c := NewRedisCache(client, cfg)
	cc = c

	ctx := context.Background()
	if _, err := c.GetOrLoad(ctx, "k"); err != nil {
		t.Fatalf("GetOrLoad: %v", err)
	}
	got, err := c.Get(ctx, "k")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got == nil || got.Name != "fresh-v1" {
		t.Fatalf("在途回源旧值覆盖了显式写入的新值: got=%+v", got)
	}
}

// TestGetOrLoad_NullMarkerGuarded：null marker 回填同走代数守卫——Source
// 返回 nil（行不存在）期间行被并发写回（Del+后续读会重新回源），marker
// 不得把「复活」的行判死整个 marker TTL。
func TestGetOrLoad_NullMarkerGuarded(t *testing.T) {
	client, _ := newTestRedisClient(t)
	loads := atomic.Int32{}
	var cfg RedisConfig[testUser]
	cfg.Prefix = "race:"
	cfg.TTL = time.Hour
	cfg.NullTTL = time.Minute
	cfg.Serializer = defaultSerializer[testUser]
	cfg.Deserializer = defaultDeserializer[testUser]
	var cc *RedisCache[testUser]
	cfg.Source = func(_ context.Context, key string) (*testUser, error) {
		if loads.Add(1) == 1 {
			// 竞态交错：Source 期间行复活（并发实例 c.Set，bump 代数）
			if err := cc.Set(context.Background(), "k", &testUser{Name: "revived"}); err != nil {
				t.Fatalf("concurrent set: %v", err)
			}
		}
		return nil, nil
	}
	c := NewRedisCache(client, cfg)
	cc = c

	ctx := context.Background()
	if v, err := c.GetOrLoad(ctx, "k"); v != nil || err != nil {
		t.Fatalf("first GetOrLoad: v=%v err=%v", v, err)
	}
	// marker 若已落缓存，第二次读会短路不回源（marker 防穿透）——但该
	// marker 诞生于写入之后，属穿越失效的脏 marker，不得缓存。
	got, err := c.Get(ctx, "k")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got == nil || got.Name != "revived" {
		t.Fatalf("脏 null marker 把复活的行判死: got=%+v", got)
	}
}

// TestGetOrLoad_NoInvalidationStillBackfills：守卫不误伤正常路径——无失效
// 交错时回填照常落缓存（guard 的误伤方向必须钉死：放弃是安全的，但全放弃
// 等于缓存失效）。
func TestGetOrLoad_NoInvalidationStillBackfills(t *testing.T) {
	client, _ := newTestRedisClient(t)
	var cfg RedisConfig[testUser]
	cfg.Prefix = "race:"
	cfg.TTL = time.Hour
	cfg.Serializer = defaultSerializer[testUser]
	cfg.Deserializer = defaultDeserializer[testUser]
	cfg.Source = func(_ context.Context, key string) (*testUser, error) {
		return &testUser{Name: "v1"}, nil
	}
	c := NewRedisCache(client, cfg)

	ctx := context.Background()
	if _, err := c.GetOrLoad(ctx, "k"); err != nil {
		t.Fatalf("GetOrLoad: %v", err)
	}
	got, err := c.Get(ctx, "k")
	if err != nil || got == nil || got.Name != "v1" {
		t.Fatalf("正常回填被守卫误伤: got=%+v err=%v", got, err)
	}
}

// TestDelBackfillGuard_MinimalRepro：最小复现原形态（回归锚点注释用）——
// 先填缓存→Del→确认 gen 键已推进（世代痕迹存在）。
func TestDelBackfillGuard_MinimalRepro(t *testing.T) {
	client, _ := newTestRedisClient(t)
	var cfg RedisConfig[testUser]
	cfg.Prefix = "race:"
	cfg.TTL = time.Hour
	cfg.Serializer = defaultSerializer[testUser]
	cfg.Deserializer = defaultDeserializer[testUser]
	c := NewRedisCache(client, cfg)

	ctx := context.Background()
	w := &testUser{Name: "x"}
	if err := c.Set(ctx, "k", w); err != nil {
		t.Fatalf("Set: %v", err)
	}
	genBefore, err := client.Get(ctx, c.genKey(c.fullKey("k"))).Result()
	if err != nil {
		t.Fatalf("Set 后 gen 键应在场: %v", err)
	}
	if delErr := c.Del(ctx, "k"); delErr != nil {
		t.Fatalf("Del: %v", delErr)
	}
	genAfter, err := client.Get(ctx, c.genKey(c.fullKey("k"))).Result()
	if err != nil {
		t.Fatalf("Del 后 gen 键应在场（世代痕迹）: %v", err)
	}
	if genAfter == genBefore {
		t.Fatal("Del 未推进世代——回填守卫将失效（data#357）")
	}
}

// TestSetNilFailFastUnchanged：Set 对 nil fail-fast（#247）不受世代改造影响。
func TestSetNilFailFastUnchanged(t *testing.T) {
	client, _ := newTestRedisClient(t)
	var cfg RedisConfig[testUser]
	cfg.Prefix = "race:"
	cfg.Serializer = defaultSerializer[testUser]
	cfg.Deserializer = defaultDeserializer[testUser]
	c := NewRedisCache(client, cfg)
	if err := c.Set(context.Background(), "k", nil); err == nil {
		t.Fatal("Set(nil) 必须 fail-fast（#247）")
	}
}

// --- v0.17.0 深度审计 P1-1 / v0.18.0 P1-4：世代守卫读序（同 slot 双键 Lua 快照） ---

// TestGetOrLoad_WriteBeforeSnapshotWins 确定性交错：读值与读世代是同一次
// 快照脚本（v0.18.0 起为 KEYS=[entry,gen] 的 Lua GET×2），写落在「旧实现
// 的 entry GET 已 miss、gen GET 未发生」窗口内。beforeSnapshot 钩子在快照
// 转发前同步完成一次并发 Set——新实现把这次写收进同一快照，读者必须直接
// 看到新值（不回源、更不得用旧值覆盖）；若回退为「GET entry 后再 GET gen」，
// 钩子不触发，Source 的旧值会通过写后 gen 比对覆盖新值，本用例失败。
func TestGetOrLoad_WriteBeforeSnapshotWins(t *testing.T) {
	client, _ := newTestRedisClient(t)
	rec := newRecordingClient(t, client)
	loads := atomic.Int32{}
	cfg := RedisConfig[testUser]{
		Prefix: "race:",
		TTL:    time.Hour,
		Source: func(context.Context, string) (*testUser, error) {
			loads.Add(1)
			return &testUser{Name: "stale-v0"}, nil
		},
	}
	c := NewRedisCache[testUser](rec, cfg)
	var once sync.Once
	rec.beforeSnapshot = func() {
		once.Do(func() {
			// 并发实例在快照前完成一次显式写（走完整写路径：SET + bump）。
			if err := c.Set(context.Background(), "k", &testUser{Name: "fresh-v1"}); err != nil {
				t.Errorf("concurrent set: %v", err)
			}
		})
	}

	ctx := context.Background()
	got, err := c.GetOrLoad(ctx, "k")
	if err != nil {
		t.Fatalf("GetOrLoad: %v", err)
	}
	if got == nil || got.Name != "fresh-v1" {
		t.Fatalf("写落在快照前，读者/回填却用旧值覆盖了新值（P1-1 TOCTOU 复现）: got=%+v", got)
	}
	if loads.Load() != 0 {
		t.Fatalf("快照已命中新值，不得回源（loads=%d）", loads.Load())
	}
	cached, err := c.Get(ctx, "k")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if cached == nil || cached.Name != "fresh-v1" {
		t.Fatalf("缓存里新值已被旧值覆盖: got=%+v", cached)
	}
}

// TestGetOrLoad_MissPathSingleAtomicSnapshot 结构性钉死：miss 路径只发一次
// 同 slot 双键快照脚本 KEYS=[entry, gen]、零 ARGV（不再 MGET、无串行 GET），
// 回填脚本的 genBefore 直接来自该快照。
func TestGetOrLoad_MissPathSingleAtomicSnapshot(t *testing.T) {
	client, mr := newTestRedisClient(t)
	rec := newRecordingClient(t, client)
	loads := 0
	c := NewRedisCache[testUser](rec, RedisConfig[testUser]{
		Prefix: "race:",
		TTL:    time.Hour,
		Source: func(context.Context, string) (*testUser, error) {
			loads++
			return &testUser{Name: "v1"}, nil
		},
	})
	// 预置世代痕迹：快照必须把 token 一并取回（旧实现是第二次串行 GET）。
	if err := mr.Set(c.genKey(c.fullKey("k")), "123456789"); err != nil {
		t.Fatalf("seed gen: %v", err)
	}

	ctx := context.Background()
	if _, err := c.GetOrLoad(ctx, "k"); err != nil {
		t.Fatalf("GetOrLoad: %v", err)
	}
	if loads != 1 {
		t.Fatalf("loads = %d, want 1", loads)
	}
	if got := rec.countGet(); got != 0 {
		t.Fatalf("miss 路径不得走串行 GET（TOCTOU 来源），got %d 次", got)
	}
	if got := rec.countMGet(); got != 0 {
		t.Fatalf("快照不得再用 MGET（P1-4：WRONGTYPE 会被吞成 nil），got %d 次", got)
	}
	var snapshots, backfills int
	for _, call := range rec.calls() {
		if len(call.args) == 0 {
			snapshots++
			if len(call.keys) != 2 || call.keys[0] != c.fullKey("k") || call.keys[1] != c.genKey(c.fullKey("k")) {
				t.Fatalf("快照脚本 KEYS 应为 [entry, gen]，得到 %v", call.keys)
			}
			// 双键同 slot 是脚本能发出去的前提（Cluster 下否则 CROSSSLOT）。
			assertDerivedPair(t, c, call.keys)
			continue
		}
		if len(call.args) == 3 { // backfill: genBefore, value, PX ms
			backfills++
			if call.args[0] != "123456789" {
				t.Fatalf("回填 genBefore = %v, want 来自快照的 123456789", call.args[0])
			}
		}
	}
	if snapshots != 1 {
		t.Fatalf("快照脚本调用 %d 次, want 1", snapshots)
	}
	if backfills != 1 {
		t.Fatalf("回填脚本调用 %d 次, want 1", backfills)
	}
}

// TestGetOrLoad_SnapshotHitSkipsSource 快照里条目已存在直接按命中返回：
// 不回源、不回填（miss 路径 1 次快照脚本的收益来自这里）。
func TestGetOrLoad_SnapshotHitSkipsSource(t *testing.T) {
	client, _ := newTestRedisClient(t)
	rec := newRecordingClient(t, client)
	loads := 0
	c := NewRedisCache[testUser](rec, RedisConfig[testUser]{
		Prefix: "race:",
		TTL:    time.Hour,
		Source: func(context.Context, string) (*testUser, error) {
			loads++
			return &testUser{Name: "should-not-be-called"}, nil
		},
	})
	ctx := context.Background()
	if err := c.Set(ctx, "k", &testUser{Name: "hit"}); err != nil {
		t.Fatalf("Set: %v", err)
	}
	rec.reset()

	got, err := c.GetOrLoad(ctx, "k")
	if err != nil {
		t.Fatalf("GetOrLoad: %v", err)
	}
	if got == nil || got.Name != "hit" {
		t.Fatalf("命中快照返回错误值: %+v", got)
	}
	if loads != 0 {
		t.Fatalf("命中路径调用了 Source %d 次", loads)
	}
	calls := rec.calls()
	if len(calls) != 1 || len(calls[0].args) != 0 {
		t.Fatalf("命中路径应只有 1 次快照脚本（无回填/无写），得到 %+v", calls)
	}
	if n := rec.countMGet(); n != 0 {
		t.Fatalf("命中路径不得用 MGET，got %d", n)
	}
}
