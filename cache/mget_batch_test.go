package cache

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/oekit/logx"
	"github.com/redis/go-redis/v9"
)

// --- #341：MGet 分批（大批次无上限）与 Ring 首键路由静默缺键 ---

// TestRedisCache_MGet_ChunkedByLimit 回归 #341 缺口 1：MGet 不再把整批键
// 塞进单条 MGET——按 mgetChunkSize（生产缺省 defaultMGetChunkSize=500）
// 切片循环分批，逐批汇总，结果口径与整批一致。测试注入小批量上限钉住
// 「分批次数 = ceil(n/chunk)、逐批键数 ≤ chunk、全部结果正确」。
func TestRedisCache_MGet_ChunkedByLimit(t *testing.T) {
	client, _ := newTestRedisClient(t)
	rec := newRecordingClient(t, client)
	c := NewRedisCache[testUser](rec, RedisConfig[testUser]{
		Prefix: "m:",
		TTL:    time.Minute,
		Logger: logx.Nop(),
	})
	ctx := context.Background()

	// 注入小批量上限（包内 var，distlock.releaseTimeout 同款测试注入口径）
	old := mgetChunkSize
	mgetChunkSize = 7
	t.Cleanup(func() { mgetChunkSize = old })

	const n = 50 // ceil(50/7) = 8 批
	keys := make([]string, 0, n)
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("k%02d", i)
		keys = append(keys, key)
		if err := c.Set(ctx, key, &testUser{ID: i, Name: key}); err != nil {
			t.Fatalf("Set %s: %v", key, err)
		}
	}
	// 混入缺席键（不存在 / null marker），分批解码口径必须逐批一致
	marker := "marker"
	if _, err := c.GetOrLoad(ctx, marker); err != nil { // ghost → null marker
		t.Fatalf("GetOrLoad marker: %v", err)
	}
	query := append(append([]string{}, keys...), marker, "absent")

	rec.reset()
	got, err := c.MGet(ctx, query...)
	if err != nil {
		t.Fatalf("MGet: %v", err)
	}

	// 分批次数与逐批键数
	calls := rec.mgetSnapshot()
	if want := (len(query) + 6) / 7; len(calls) != want {
		t.Fatalf("MGet 应分 %d 批执行（#341），got %d", want, len(calls))
	}
	total := 0
	for i, call := range calls {
		if len(call) > 7 {
			t.Fatalf("第 %d 批键数 %d 超过单批上限 7", i, len(call))
		}
		total += len(call)
	}
	if total != len(query) {
		t.Fatalf("分批不得丢键：各批合计 %d，want %d", total, len(query))
	}
	seen := map[string]bool{}
	for _, call := range calls {
		for _, k := range call {
			if seen[k] {
				t.Fatalf("键 %s 在多批中重复", k)
			}
			seen[k] = true
		}
	}

	// 结果口径不变：只含命中真值的键，值逐一正确
	if len(got) != n {
		t.Fatalf("MGet = %d 项, want %d（真值命中）", len(got), n)
	}
	for i, key := range keys {
		u := got[key]
		if u == nil || u.ID != i || u.Name != key {
			t.Fatalf("MGet[%s] = %+v, want ID=%d Name=%s", key, u, i, key)
		}
	}
	if _, ok := got[marker]; ok {
		t.Fatal("null marker 键应缺席")
	}
	if _, ok := got["absent"]; ok {
		t.Fatal("不存在的键应缺席")
	}
}

// TestRedisCache_MGet_UnderLimit_SingleBatch 钉住缺省口径的另一半：未超
// 上限的批次仍是一次 MGET（分批只对超限大批次生效，小批次零额外往返）。
func TestRedisCache_MGet_UnderLimit_SingleBatch(t *testing.T) {
	client, _ := newTestRedisClient(t)
	rec := newRecordingClient(t, client)
	c := NewRedisCache[testUser](rec, RedisConfig[testUser]{Prefix: "m:", Logger: logx.Nop()})
	ctx := context.Background()
	for _, k := range []string{"a", "b", "c"} {
		if err := c.Set(ctx, k, &testUser{Name: k}); err != nil {
			t.Fatalf("Set %s: %v", k, err)
		}
	}
	rec.reset()
	if _, err := c.MGet(ctx, "a", "b", "c"); err != nil {
		t.Fatalf("MGet: %v", err)
	}
	if n := rec.countMGet(); n != 1 {
		t.Fatalf("未超上限应单批 MGET（1 次），got %d 次", n)
	}
}

// --- Ring 形态（#341 缺口 2）：裸 MGET 按首键路由，其余分片键静默缺键 ---

// mgetCmdCounter 经 go-redis Hook 统计 Ring 上实际下发的 GET/MGET 命令数
// （钉住降级路径：不再发 MGET、逐键 GET）。
type mgetCmdCounter struct {
	mu   sync.Mutex
	mget int
	get  int
}

func (h *mgetCmdCounter) bump(name string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch name {
	case "mget":
		h.mget++
	case "get":
		h.get++
	}
}

func (h *mgetCmdCounter) snapshot() (mget, get int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.mget, h.get
}

func (h *mgetCmdCounter) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *mgetCmdCounter) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.bump(cmd.Name())
		return next(ctx, cmd)
	}
}

func (h *mgetCmdCounter) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			h.bump(cmd.Name())
		}
		return next(ctx, cmds)
	}
}

// newTwoShardRing 起两个 miniredis 分片构造真实 *redis.Ring，并返回一对
// 路由到**不同**分片的键（用 Ring 自己的路由函数探测，确定性挑选）。
func newTwoShardRing(t *testing.T) (*redis.Ring, string, string, *redis.Client, *redis.Client) {
	t.Helper()
	mr1 := miniredis.RunT(t)
	mr2 := miniredis.RunT(t)
	ring := redis.NewRing(&redis.RingOptions{
		Addrs: map[string]string{"s1": mr1.Addr(), "s2": mr2.Addr()},
	})
	t.Cleanup(func() { _ = ring.Close() })

	shardOf := make(map[string]*redis.Client)
	var keyA, keyB string
	for i := 0; i < 64 && (keyA == "" || keyB == ""); i++ {
		key := fmt.Sprintf("mgetring:probe:%d", i)
		shard, err := ring.GetShardClientForKey(key)
		if err != nil {
			t.Fatalf("GetShardClientForKey(%q): %v", key, err)
		}
		shardOf[key] = shard
		switch {
		case keyA == "":
			keyA = key
		case shard != shardOf[keyA] && keyB == "":
			keyB = key
		}
	}
	if keyA == "" || keyB == "" {
		t.Fatal("两分片 Ring 上找不到路由到不同分片的键对（探测前提破坏）")
	}
	shardA, _ := ring.GetShardClientForKey(keyA)
	shardB, _ := ring.GetShardClientForKey(keyB)
	return ring, keyA, keyB, shardA, shardB
}

// TestRedisCache_MGet_RingDegradedToPerKeyGet 回归 #341 缺口 2：go-redis
// 的 Ring 对单条命令按首键路由（cmdShard），裸 MGET 的其余分片键被静默
// 当 miss 返回（无任何错误）。修复后 RedisCache.MGet 在 Ring 形态自动降级
// 为逐键 GET：两分片的键全部正确读回、不再下发 MGET、降级 Warn 每实例
// 一次（第二次调用不再刷屏）。
func TestRedisCache_MGet_RingDegradedToPerKeyGet(t *testing.T) {
	ring, keyA, keyB, shardA, shardB := newTwoShardRing(t)
	ctx := context.Background()

	// 值直写各键所在分片（绕过 cache 封装，钉住物理分布）
	if err := shardA.Set(ctx, keyA, `{"ID":1,"Name":"on-shard-a"}`, time.Minute).Err(); err != nil {
		t.Fatalf("shardA.Set: %v", err)
	}
	if err := shardB.Set(ctx, keyB, `{"ID":2,"Name":"on-shard-b"}`, time.Minute).Err(); err != nil {
		t.Fatalf("shardB.Set: %v", err)
	}

	// 钉住旧实现的危害面（go-redis 语义前提）：裸 ring.MGet 按首键路由，
	// 只命中 keyA 所在分片——keyB 被静默当 nil 返回，无错误信号。
	res, err := ring.MGet(ctx, keyA, keyB).Result()
	if err != nil {
		t.Fatalf("裸 ring.MGet（危害对照）: %v", err)
	}
	if res[0] == nil {
		t.Fatal("对照前提破坏：首键应命中其所在分片")
	}
	if res[1] != nil {
		t.Fatal("对照前提破坏：跨分片键应被裸 MGET 静默当 miss（nil）")
	}

	counter := &mgetCmdCounter{}
	ring.AddHook(counter)
	logger := &warnCounter{Logger: logx.Nop()}
	c := NewRedisCache[testUser](ring, RedisConfig[testUser]{
		Prefix: "", // fullKey == key：路由探测与缓存读写同一键形态
		TTL:    time.Minute,
		Logger: logger,
	})

	// 修复后：Ring 形态降级逐键 GET，两分片键全部正确读回
	got, err := c.MGet(ctx, keyA, keyB)
	if err != nil {
		t.Fatalf("MGet: %v", err)
	}
	u := got[keyA]
	if u == nil || u.ID != 1 || u.Name != "on-shard-a" {
		t.Fatalf("MGet[%s] = %+v, want on-shard-a", keyA, u)
	}
	u = got[keyB]
	if u == nil || u.ID != 2 || u.Name != "on-shard-b" {
		t.Fatalf("MGet[%s] = %+v, want on-shard-b（修复前裸 MGET 此键静默缺席）", keyB, u)
	}

	// 降级路径下发的是逐键 GET，不是 MGET
	if mgetN, getN := counter.snapshot(); mgetN != 0 || getN != 2 {
		t.Fatalf("Ring 降级应为逐键 GET（get=2, mget=0），got get=%d mget=%d", getN, mgetN)
	}

	// 降级 Warn 每实例一次：首次调用已记 1 条，再次调用不刷屏
	if w := logger.warns(); w != 1 {
		t.Fatalf("首次 Ring MGet 应 Warn 一次，got %d", w)
	}
	if _, secondErr := c.MGet(ctx, keyA, keyB); secondErr != nil {
		t.Fatalf("MGet second: %v", secondErr)
	}
	if w := logger.warns(); w != 1 {
		t.Fatalf("降级 Warn 应每实例只一次（不刷屏），got %d", w)
	}

	// 单键缺席口径与分批路径一致：不存在的键缺席、不报错
	got2, err := c.MGet(ctx, keyA, "mgetring:absent")
	if err != nil {
		t.Fatalf("MGet with absent: %v", err)
	}
	if _, ok := got2["mgetring:absent"]; ok {
		t.Fatal("缺席键不得出现在结果中")
	}
}
