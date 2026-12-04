package cache

import (
	"context"
	"encoding/hex"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// --- v0.17.0 深度审计回归：P1-2 / P2-1 / P2-2 ---

// scriptCall 记录一次脚本调用（Eval/EvalSha 统一形态）。
type scriptCall struct {
	keys []string
	args []any
}

// recordingClient 包装真实 client，白盒记录脚本调用、MGET/GET 与
// TxPipeline 使用情况（嵌入接口只覆盖关心的方法，其余原样转发）。
type recordingClient struct {
	redis.UniversalClient

	mu              sync.Mutex
	scriptCalls     []scriptCall
	mgetCalls       [][]string
	getCalls        []string
	txPipelineCalls int

	// beforeMGet 在每次 MGET 转发前同步执行（确定性交错钩子）。
	beforeMGet func()
}

func (r *recordingClient) record(keys []string, args []any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.scriptCalls = append(r.scriptCalls, scriptCall{
		keys: append([]string(nil), keys...),
		args: append([]any(nil), args...),
	})
}

func (r *recordingClient) calls() []scriptCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]scriptCall(nil), r.scriptCalls...)
}

func (r *recordingClient) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.scriptCalls = nil
	r.mgetCalls = nil
	r.getCalls = nil
	r.txPipelineCalls = 0
}

func (r *recordingClient) countMGet() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.mgetCalls)
}

func (r *recordingClient) countGet() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.getCalls)
}

func (r *recordingClient) mgetKeys() [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]string(nil), r.mgetCalls...)
}

func (r *recordingClient) Get(ctx context.Context, key string) *redis.StringCmd {
	r.mu.Lock()
	r.getCalls = append(r.getCalls, key)
	r.mu.Unlock()
	return r.UniversalClient.Get(ctx, key)
}

func (r *recordingClient) MGet(ctx context.Context, keys ...string) *redis.SliceCmd {
	if r.beforeMGet != nil {
		r.beforeMGet()
	}
	r.mu.Lock()
	r.mgetCalls = append(r.mgetCalls, append([]string(nil), keys...))
	r.mu.Unlock()
	return r.UniversalClient.MGet(ctx, keys...)
}

func (r *recordingClient) Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	r.record(keys, args)
	return r.UniversalClient.Eval(ctx, script, keys, args...)
}

func (r *recordingClient) EvalSha(ctx context.Context, sha1 string, keys []string, args ...any) *redis.Cmd {
	r.record(keys, args)
	return r.UniversalClient.EvalSha(ctx, sha1, keys, args...)
}

func (r *recordingClient) TxPipeline() redis.Pipeliner {
	r.mu.Lock()
	r.txPipelineCalls++
	r.mu.Unlock()
	return r.UniversalClient.TxPipeline()
}

func (r *recordingClient) Pipeline() redis.Pipeliner {
	return &recordingPipeliner{Pipeliner: r.UniversalClient.Pipeline(), rec: r}
}

// recordingPipeliner 记录批量脚本（DelBatch 走非事务 Pipeline + 逐键 Eval）。
type recordingPipeliner struct {
	redis.Pipeliner
	rec *recordingClient
}

func (p *recordingPipeliner) Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	p.rec.record(keys, args)
	return p.Pipeliner.Eval(ctx, script, keys, args...)
}

// newRecordingClient 包装 miniredis client 并预加载三个脚本——Script.Run
// 首次 EVALSHA 得 NOSCRIPT 后会回退 EVAL，预加载让每次写只产生一条记录。
func newRecordingClient(t *testing.T, client redis.UniversalClient) *recordingClient {
	t.Helper()
	rec := &recordingClient{UniversalClient: client}
	ctx := context.Background()
	for _, src := range []string{setWithGenerationSource, delWithGenerationSource, backfillIfUnchangedSource} {
		if err := rec.ScriptLoad(ctx, src).Err(); err != nil {
			t.Fatalf("script preload: %v", err)
		}
	}
	return rec
}

// testHashTag 复刻 Redis Cluster hash-tag 解析（首个 '{' 到其后首个非空 '}'）。
func testHashTag(key string) (string, bool) {
	s := strings.IndexByte(key, '{')
	if s < 0 {
		return "", false
	}
	e := strings.IndexByte(key[s+1:], '}')
	if e <= 0 {
		return "", false
	}
	return key[s+1 : s+e+1], true
}

// assertDerivedPair 断言脚本 KEYS 恰好是一对 (entry, gen)（顺序不限）：
// gen == genKey(entry)，且在 Cluster hash-tag 语义下两键同 slot——
// entry 自带 tag 时 gen 的 tag 必须与 entry 相同；entry 无 tag 时 gen 的
// 整串 tag（gen:{<entry>}）必须等于 entry 本身。
func assertDerivedPair(t *testing.T, c *RedisCache[testUser], keys []string) {
	t.Helper()
	if len(keys) != 2 {
		t.Fatalf("脚本 KEYS 应恰好 2 个（entry+gen），得到 %v", keys)
	}
	k0, k1 := keys[0], keys[1]
	entryFirst := c.genKey(k0) == k1
	genFirst := c.genKey(k1) == k0
	if entryFirst == genFirst {
		t.Fatalf("脚本 KEYS 不是一条 (entry, gen) 派生对: %v", keys)
	}
	entry := k0
	if genFirst {
		entry = k1
	}
	gen := c.genKey(entry)
	entryTag, entryTagged := testHashTag(entry)
	genTag, genTagged := testHashTag(gen)
	if entryTagged {
		if !genTagged || genTag != entryTag {
			t.Fatalf("entry/gen 不同 slot：entry=%q(tag=%q) gen=%q(tag=%q)", entry, entryTag, gen, genTag)
		}
		return
	}
	if !genTagged || genTag != entry {
		t.Fatalf("无 tag entry 的 gen tag 必须等于整条 entry（同 slot）：entry=%q gen=%q genTag=%q", entry, gen, genTag)
	}
}

// TestGenKey_ClusterSlotInvariant 世代键推导的两种形态：无 tag 与自带 tag。
func TestGenKey_ClusterSlotInvariant(t *testing.T) {
	tests := []struct {
		name    string
		prefix  string
		key     string
		wantGen string
	}{
		{
			name:    "无 tag：整条 fullKey 作 gen tag",
			prefix:  "app:user:",
			key:     "42",
			wantGen: "gen:{app:user:42}",
		},
		{
			name:    "Prefix 自带 tag：沿用 prefix 的 tag",
			prefix:  "{tenant}:app:",
			key:     "42",
			wantGen: "gen:{tenant}:{tenant}:app:42",
		},
		{
			name:    "Key 自带 tag（prefix 无 tag）：沿用 key 的 tag",
			prefix:  "app:",
			key:     "{tenant}:42",
			wantGen: "gen:{tenant}:app:{tenant}:42",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := NewRedisCache[testUser](nil, RedisConfig[testUser]{Prefix: tc.prefix})
			fullKey := c.fullKey(tc.key)
			if got := c.genKey(fullKey); got != tc.wantGen {
				t.Fatalf("genKey(%q) = %q, want %q", fullKey, got, tc.wantGen)
			}
			entryTag, entryTagged := testHashTag(fullKey)
			genTag, genTagged := testHashTag(c.genKey(fullKey))
			if entryTagged {
				if !genTagged || genTag != entryTag {
					t.Fatalf("tag 不一致：entry tag=%q gen tag=%q", entryTag, genTag)
				}
				return
			}
			if !genTagged || genTag != fullKey {
				t.Fatalf("无 tag 键 slot 不变量破坏：fullKey=%q gen tag=%q", fullKey, genTag)
			}
		})
	}
}

// TestGenKey_SharedTagStillUnique 共享同一 hash tag 的两个条目键不得共享
// 世代键（否则一个键的写会误放弃另一个键的在途回填）。
func TestGenKey_SharedTagStillUnique(t *testing.T) {
	c := NewRedisCache[testUser](nil, RedisConfig[testUser]{Prefix: "{tenant}:app:"})
	a := c.genKey(c.fullKey("a"))
	b := c.genKey(c.fullKey("b"))
	if a == b {
		t.Fatalf("同 tag 的不同条目键共享了世代键: %q", a)
	}
	for _, k := range []string{a, b} {
		if tag, ok := testHashTag(k); !ok || tag != "tenant" {
			t.Fatalf("gen 键 %q tag 应为 tenant, got %q/%v", k, tag, ok)
		}
	}
}

// TestWritePaths_NoTxPipeline_SameSlotScripts P1-2 回归：Set/SetWithTTL/
// SetRaw/Del/DelBatch 全部走「每键一个 Lua 脚本」（不再 TxPipeline/MULTI），
// 且每次脚本调用的两键同 slot（tagged Prefix 形态与无 tag 形态）。
func TestWritePaths_NoTxPipeline_SameSlotScripts(t *testing.T) {
	client, mr := newTestRedisClient(t)
	rec := newRecordingClient(t, client)
	c := NewRedisCache[testUser](rec, RedisConfig[testUser]{
		Prefix: "{tenant}:app:",
		TTL:    time.Minute,
	})
	ctx := context.Background()

	if err := c.Set(ctx, "a", &testUser{ID: 1}); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := c.SetWithTTL(ctx, "b", &testUser{ID: 2}, time.Minute); err != nil {
		t.Fatalf("SetWithTTL: %v", err)
	}
	if err := c.SetRaw(ctx, "c", []byte(`{"ID":3}`), time.Minute); err != nil {
		t.Fatalf("SetRaw: %v", err)
	}
	if err := c.Del(ctx, "a"); err != nil {
		t.Fatalf("Del: %v", err)
	}
	if err := c.DelBatch(ctx, "b", "c"); err != nil {
		t.Fatalf("DelBatch: %v", err)
	}

	if rec.txPipelineCalls != 0 {
		t.Fatalf("写路径仍在用 TxPipeline/MULTI（Cluster 跨 slot 必然失败）: %d 次", rec.txPipelineCalls)
	}
	calls := rec.calls()
	if len(calls) != 6 { // Set + SetWithTTL + SetRaw + Del + DelBatch×2
		t.Fatalf("脚本调用数 = %d, want 6: %+v", len(calls), calls)
	}
	for i, call := range calls {
		assertDerivedPair(t, c, call.keys)
		if i < 4 && call.keys[0] != c.fullKey([]string{"a", "b", "c", "a"}[i]) {
			t.Fatalf("call %d 的 KEYS[0] 应为条目键，得到 %v", i, call.keys)
		}
	}
	// 白盒钉住 tagged Prefix 下的具体形态：gen 键 tag 与条目键同 slot。
	wantGen := "gen:{tenant}:{tenant}:app:a"
	if calls[0].keys[1] != wantGen {
		t.Fatalf("Set gen key = %q, want %q", calls[0].keys[1], wantGen)
	}
	// DelBatch 的两次调用逐键推进，gen 键互不相同。
	if calls[4].keys[1] == calls[5].keys[1] {
		t.Fatalf("DelBatch 两个键共享 gen 键: %v", calls[4].keys)
	}
	for _, key := range []string{"b", "c"} {
		if !mr.Exists(c.genKey(c.fullKey(key))) {
			t.Fatalf("DelBatch 未为 %q 留下世代痕迹", key)
		}
	}
}

// TestWritePaths_NoTagPrefix_SameSlot 无 tag 形态下写脚本同样成立（回归
// 旧形态 gen:{fullKey} 在无 tag 时本就同 slot）。
func TestWritePaths_NoTagPrefix_SameSlot(t *testing.T) {
	client, _ := newTestRedisClient(t)
	rec := newRecordingClient(t, client)
	c := NewRedisCache[testUser](rec, RedisConfig[testUser]{Prefix: "app:", TTL: time.Minute})
	ctx := context.Background()

	if err := c.Set(ctx, "k", &testUser{ID: 1}); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := c.DelBatch(ctx, "k1", "k2"); err != nil {
		t.Fatalf("DelBatch: %v", err)
	}
	if rec.txPipelineCalls != 0 {
		t.Fatalf("TxPipeline 调用 %d 次", rec.txPipelineCalls)
	}
	for _, call := range rec.calls() {
		assertDerivedPair(t, c, call.keys)
	}
	if got := rec.calls()[0].keys[1]; got != "gen:{app:k}" {
		t.Fatalf("无 tag Set gen key = %q, want gen:{app:k}", got)
	}
}

// TestGeneration_RandomTokenShortTTL P2-1：bump 写随机 token（十六进制），
// genTTL 从 48h 降到 10min 量级；两次 bump token 不同，gen 过期后条目仍在
// （不再为每次写续期 48h 键）。
func TestGeneration_RandomTokenShortTTL(t *testing.T) {
	client, mr := newTestRedisClient(t)
	c := NewRedisCache[testUser](client, RedisConfig[testUser]{Prefix: "g:", TTL: time.Hour})
	ctx := context.Background()

	if err := c.Set(ctx, "k", &testUser{ID: 1, Name: "v1"}); err != nil {
		t.Fatalf("Set: %v", err)
	}
	gk := c.genKey(c.fullKey("k"))
	tok1, err := mr.Get(gk)
	if err != nil {
		t.Fatalf("gen key: %v", err)
	}
	if len(tok1) != genTokenBytes*2 {
		t.Fatalf("gen token 长度 = %d, want %d 十六进制字符（随机 token，非 INCR 计数）", len(tok1), genTokenBytes*2)
	}
	if _, decErr := hex.DecodeString(tok1); decErr != nil {
		t.Fatalf("gen token 不是十六进制: %q (%v)", tok1, decErr)
	}
	if ttl := mr.TTL(gk); ttl <= 0 || ttl > genTTL {
		t.Fatalf("gen TTL = %v, want (0, %v]", ttl, genTTL)
	}
	if ttl := mr.TTL(c.fullKey("k")); ttl <= 0 || ttl > time.Hour {
		t.Fatalf("entry TTL = %v, want (0, 1h]", ttl)
	}

	if err = c.Set(ctx, "k", &testUser{ID: 2, Name: "v2"}); err != nil {
		t.Fatalf("second Set: %v", err)
	}
	tok2, err := mr.Get(gk)
	if err != nil {
		t.Fatalf("gen key after second Set: %v", err)
	}
	if tok1 == tok2 {
		t.Fatalf("两次 bump 的 token 相同（%q）——随机 token 断言失败", tok1)
	}

	// 短 TTL：10min 后 gen 自然过期，条目（1h）仍在。
	mr.FastForward(genTTL + time.Second)
	if mr.Exists(gk) {
		t.Fatal("gen 键应在 genTTL 后过期（48h 存储放大应已消除）")
	}
	if !mr.Exists(c.fullKey("k")) {
		t.Fatal("条目键不得随 gen TTL 过期")
	}
}

// TestGeneration_ExpiryResetNoFalsePass P2-1 核心回归：gen 键过期/丢失后从
// 零重建，不得与过期前捕获的快照「假相等」放行回填。旧实现 INCR 从 1 重计：
// genBefore="1"、重建后仍为 "1" ⇒ 旧值覆盖新值。新实现随机 token 恒不等。
func TestGeneration_ExpiryResetNoFalsePass(t *testing.T) {
	client, mr := newTestRedisClient(t)
	c := NewRedisCache[testUser](client, RedisConfig[testUser]{Prefix: "reset:", TTL: 24 * time.Hour})
	ctx := context.Background()

	v1 := &testUser{ID: 1, Name: "v1"}
	v2 := &testUser{ID: 2, Name: "v2"}
	if err := c.Set(ctx, "k", v1); err != nil {
		t.Fatalf("Set v1: %v", err)
	}
	gk := c.genKey(c.fullKey("k"))
	genBefore, err := mr.Get(gk)
	if err != nil {
		t.Fatalf("gen before: %v", err)
	}

	// 模拟 gen 键过期（真实过期由 TestGeneration_RandomTokenShortTTL 覆盖；
	// 此处直接删键，确定性复现「重建后从零开始」的旧碰撞形态）。
	mr.Del(gk)
	if mr.Exists(gk) {
		t.Fatal("gen 键删除失败")
	}

	if err = c.Set(ctx, "k", v2); err != nil {
		t.Fatalf("Set v2: %v", err)
	}
	genAfter, err := mr.Get(gk)
	if err != nil {
		t.Fatalf("gen after rebuild: %v", err)
	}
	if genBefore == genAfter {
		t.Fatalf("过期重建后 token 相同（%q）——计数重置碰撞回归", genAfter)
	}

	// 过期前捕获的快照回填：必须被守卫放弃，v2 存活。
	stale, err := defaultSerializer(v1)
	if err != nil {
		t.Fatalf("serialize stale: %v", err)
	}
	c.backfillGuarded(ctx, c.fullKey("k"), genBefore, string(stale), time.Hour)

	got, err := c.Get(ctx, "k")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got == nil || got.Name != "v2" {
		t.Fatalf("gen 重建后旧值假放行覆盖了新值: got=%+v", got)
	}
}

// TestNewRedisCache_NegativeTTLPanics P2-2：cfg.TTL < 0 构造期 fail-fast
// （对齐 ratelimit 构造器先例），不再让 Set 静默写永久键、回填 PX 负值报错。
func TestNewRedisCache_NegativeTTLPanics(t *testing.T) {
	for _, ttl := range []time.Duration{-1, -time.Nanosecond, -time.Second, -time.Hour} {
		ttl := ttl
		func() {
			defer func() {
				r := recover()
				if r == nil {
					t.Errorf("TTL=%v 未在构造期 fail-fast", ttl)
					return
				}
				if msg, ok := r.(string); !ok || !strings.Contains(msg, "TTL") {
					t.Errorf("panic 信息应说明 TTL: %v", r)
				}
			}()
			NewRedisCache[testUser](nil, RedisConfig[testUser]{Prefix: "x:", TTL: ttl})
		}()
	}

	// 0（缺省）与正值不受影响。
	NewRedisCache[testUser](nil, RedisConfig[testUser]{Prefix: "x:"})
	NewRedisCache[testUser](nil, RedisConfig[testUser]{Prefix: "x:", TTL: time.Millisecond})
}

// TestTTLMillis_Clamp 量化护栏：亚毫秒/非正值一律抬到 1ms；正常值原样。
func TestTTLMillis_Clamp(t *testing.T) {
	tests := []struct {
		in   time.Duration
		want int64
	}{
		{in: 0, want: 1},
		{in: -time.Second, want: 1},
		{in: time.Nanosecond, want: 1},
		{in: 500 * time.Microsecond, want: 1},
		{in: time.Millisecond, want: 1},
		{in: 1500 * time.Microsecond, want: 1},
		{in: 2 * time.Millisecond, want: 2},
		{in: time.Minute, want: 60_000},
	}
	for _, tc := range tests {
		if got := ttlMillis(tc.in); got != tc.want {
			t.Errorf("ttlMillis(%v) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

// TestWriteAndBackfill_SubMillisecondTTLClamped P2-2：亚毫秒 cfg.TTL 在
// Set 与 GetOrLoad 回填两条路径上都必须抬到 1ms（PX 0 会被 Redis 拒绝，
// 回填曾静默失败）；Del 的 gen TTL 用量化值。
func TestWriteAndBackfill_SubMillisecondTTLClamped(t *testing.T) {
	client, _ := newTestRedisClient(t)
	rec := newRecordingClient(t, client)
	c := NewRedisCache[testUser](rec, RedisConfig[testUser]{
		Prefix: "sub:",
		TTL:    500 * time.Microsecond,
		Source: func(context.Context, string) (*testUser, error) {
			return &testUser{ID: 1, Name: "v1"}, nil
		},
	})
	ctx := context.Background()

	if _, err := c.GetOrLoad(ctx, "k"); err != nil {
		t.Fatalf("GetOrLoad: %v", err)
	}
	if err := c.Set(ctx, "k2", &testUser{ID: 2}); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := c.SetWithTTL(ctx, "k3", &testUser{ID: 3}, 250*time.Microsecond); err != nil {
		t.Fatalf("SetWithTTL: %v", err)
	}
	if err := c.Del(ctx, "k2"); err != nil {
		t.Fatalf("Del: %v", err)
	}

	var backfills, sets, dels int
	for _, call := range rec.calls() {
		switch len(call.args) {
		case 3: // backfill: genBefore, value, PX ms
			backfills++
			if call.args[2] != int64(1) {
				t.Fatalf("回填 PX = %v, want 1ms（亚毫秒 TTL 必须抬升）", call.args[2])
			}
		case 4: // set: value, PX ms, token, genTTL ms
			sets++
			if call.args[1] != int64(1) {
				t.Fatalf("Set PX = %v, want 1ms", call.args[1])
			}
		case 2: // del: token, genTTL ms
			dels++
			if call.args[1] != genTTL.Milliseconds() {
				t.Fatalf("Del gen TTL = %v, want %v", call.args[1], genTTL.Milliseconds())
			}
		default:
			t.Fatalf("未知脚本参数形态: %+v", call)
		}
	}
	if backfills != 1 || sets != 2 || dels != 1 {
		t.Fatalf("脚本调用计数 backfills=%d sets=%d dels=%d, want 1/2/1", backfills, sets, dels)
	}
}
