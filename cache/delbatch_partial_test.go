package cache

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/oekit/logx"
	"github.com/redis/go-redis/v9"
)

// --- v0.18.0 深度审计 P2-10：DelBatch 部分成功可观测 ---

// partialFailPipeliner 让指定键的 Eval 返回一条**未入队**的失败命令（服务端
// 命令级错误的确定性替身）：其余命令照常执行，Exec 本身不返回该错误——正
// 是「首错之外还有逐命令结果」的形态，用来验证 DelBatch 的逐条聚合。
type partialFailPipeliner struct {
	redis.Pipeliner
	failKey string
	failed  bool
}

func (p *partialFailPipeliner) Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	if !p.failed && len(keys) > 0 && keys[0] == p.failKey {
		p.failed = true
		cmd := redis.NewCmd(ctx)
		cmd.SetErr(errors.New("WRONGTYPE Operation against a key holding the wrong kind of value"))
		return cmd
	}
	return p.Pipeliner.Eval(ctx, script, keys, args...)
}

// partialFailClient 包装真实 client，仅替换 Pipeline()。
type partialFailClient struct {
	redis.UniversalClient
	failKey string
}

func (c *partialFailClient) Pipeline() redis.Pipeliner {
	return &partialFailPipeliner{Pipeliner: c.UniversalClient.Pipeline(), failKey: c.failKey}
}

// TestDelBatch_PartialSuccessAggregated 一个键正常、另一个键的命令失败：
//   - 返回错误非 nil（逐命令聚合而非只透传首错），错误标注失败键名；
//   - 正常键已删除（部分成功语义：不因同批其他键失败而回滚/丢弃）。
//
// 为什么不直接「HSET 造 WRONGTYPE」：本包删除脚本是 `DEL key` + `SET gen`，
// 真实 Redis 的 SET 对任意类型都覆盖写、DEL 也不挑类型——类型冲突本身不会
// 让脚本报 WRONGTYPE（miniredis 行为一致，见
// TestDelBatch_TypeConflictKeysStillSucceed）。因此这里在命令边界注入
// WRONGTYPE 形态的错误（服务端单键失败的确定性替身），专门覆盖 P2-10 的
// 聚合与部分成功契约，而不依赖一个在真实 Redis 上不成立的前提。
func TestDelBatch_PartialSuccessAggregated(t *testing.T) {
	client, mr := newTestRedisClient(t)
	c := NewRedisCache[testUser](client, RedisConfig[testUser]{
		Prefix: "db:",
		TTL:    time.Hour,
		Logger: logx.Nop(),
	})
	ctx := context.Background()

	if err := c.Set(ctx, "good", &testUser{ID: 1}); err != nil {
		t.Fatalf("Set good: %v", err)
	}
	if err := c.Set(ctx, "bad", &testUser{ID: 2}); err != nil {
		t.Fatalf("Set bad: %v", err)
	}

	failing := NewRedisCache[testUser](&partialFailClient{
		UniversalClient: client,
		failKey:         c.fullKey("bad"),
	}, RedisConfig[testUser]{Prefix: "db:", TTL: time.Hour, Logger: logx.Nop()})

	err := failing.DelBatch(ctx, "good", "bad")
	if err == nil {
		t.Fatal("部分失败必须返回非 nil 错误")
	}
	if !strings.Contains(err.Error(), "WRONGTYPE") {
		t.Fatalf("聚合错误应保留命令错误: %v", err)
	}
	if !strings.Contains(err.Error(), c.fullKey("bad")) {
		t.Fatalf("聚合错误应标注失败键名 %q: %v", c.fullKey("bad"), err)
	}
	if strings.Contains(err.Error(), c.fullKey("good")) {
		t.Fatalf("成功键不应出现在错误里: %v", err)
	}

	// 部分成功：good 已删除（不因同批其他键失败而丢弃），bad 未执行仍存在。
	if mr.Exists(c.fullKey("good")) {
		t.Fatal("正常键应已删除（部分成功语义）")
	}
	if !mr.Exists(c.fullKey("bad")) {
		t.Fatal("失败键的命令未入队，不应被删除（测试替身前提破坏）")
	}
}

// TestDelBatch_TypeConflictKeysStillSucceed 钉住真实类型语义：条目/世代键
// 被 hash 占用时 DEL 与 SET 都不受类型限制（SET 覆盖任意类型）——删除批次
// 成功，不产生 WRONGTYPE。这是上面注释中「HSET 造不出失败」前提的回归锚点。
func TestDelBatch_TypeConflictKeysStillSucceed(t *testing.T) {
	client, mr := newTestRedisClient(t)
	c := NewRedisCache[testUser](client, RedisConfig[testUser]{Prefix: "db:", TTL: time.Hour, Logger: logx.Nop()})
	ctx := context.Background()

	if err := c.Set(ctx, "h", &testUser{ID: 1}); err != nil {
		t.Fatalf("Set: %v", err)
	}
	fullKey := c.fullKey("h")
	genKey := c.genKey(fullKey)
	mr.Del(fullKey)
	mr.Del(genKey)
	mr.HSet(fullKey, "field", "v")
	mr.HSet(genKey, "field", "v")

	if err := c.DelBatch(ctx, "h"); err != nil {
		t.Fatalf("DEL+SET 脚本对类型冲突键不应报错（SET 覆盖任意类型）: %v", err)
	}
	if mr.Exists(fullKey) {
		t.Fatal("类型冲突条目键应被 DEL 删除")
	}
	if typ := mr.Type(genKey); typ != "string" {
		t.Fatalf("世代键应被 SET 覆盖为 string, got %q", typ)
	}
}

// TestDelBatch_AllSuccessNil 正常批次仍返回 nil（聚合不误报）。
func TestDelBatch_AllSuccessNil(t *testing.T) {
	client, _ := newTestRedisClient(t)
	c := NewRedisCache[testUser](client, RedisConfig[testUser]{Prefix: "db:", TTL: time.Hour, Logger: logx.Nop()})
	ctx := context.Background()
	if err := c.Set(ctx, "a", &testUser{ID: 1}); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := c.DelBatch(ctx, "a", "missing"); err != nil {
		t.Fatalf("全成功批次应返回 nil: %v", err)
	}
}
