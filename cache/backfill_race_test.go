package cache

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// --- data#357 回归：写后失效 vs 在途回源（确定性交错，Source 钩子内做失效） ---

// mustJSON 测试内联序列化（对齐内置 JSON 编解码的字节形态）。
func mustJSON(t *testing.T, v *testUser) []byte {
	t.Helper()
	b, err := defaultSerializer(v)
	if err != nil {
		t.Fatalf("serialize: %v", err)
	}
	return b
}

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
	if err := c.Del(ctx, "k"); err != nil {
		t.Fatalf("Del: %v", err)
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
