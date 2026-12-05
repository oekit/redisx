//go:build integration

package cache

// 真实 Redis 集成测试（build tag integration）：本仓单测全部跑 miniredis，
// 本文件把若干「只在推理层」的平台假设钉在真实 redis-server 上（Redis 7.x）：
//
//   - 快照 Lua 的 GET 对 WRONGTYPE 键直接报错（MGET 会把类型冲突吞成 nil）；
//   - MULTI/EXEC 的运行期错误不回滚、不中断后续命令（守卫盲区的来源）；
//   - 世代 token 的十进制形态让旧写者的 INCR 成功，从而只触发「放弃回填」
//     而不是「主值已写、gen 未 bump」。
//
// 运行：REDIS_ADDR=127.0.0.1:16379 GOWORK=off go test -tags=integration ./cache/
// REDIS_ADDR 缺省 127.0.0.1:16379；连接失败整组跳过（CI 无 service 时安全）。

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/oekit/logx"
	"github.com/redis/go-redis/v9"
)

// realRedisDB 是本包集成测试独占的 DB 序号：`go test ./...` 会并行执行多个
// 包的测试二进制、共享同一 Redis 实例——若都用 DB 0，某包「每测试前
// FlushDB」会在另一包用例中途清空全部键（distlock 的 700 个种子槽、
// cache 的在途回填都可能被抹掉）。按包隔离 DB 后，FlushDB 的隔离语义才
// 真正成立（redis 默认 16 个 DB，CI 的 redis:7-alpine 同样满足）。
const realRedisDB = 1

// newRealRedisClient 连接真实 Redis 并做每测试前的 FlushDB。
// Redis 不可达时整组跳过（t.Skip），保证没有 service 的环境仍是绿。
func newRealRedisClient(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:16379"
	}
	client := redis.NewClient(&redis.Options{
		Addr:         addr,
		DB:           realRedisDB,
		DialTimeout:  time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
		// -1 = 关闭命令重试：连不上时快速失败并 Skip，不在拨号上耗重试预算。
		MaxRetries: -1,
	})
	ctx := context.Background()
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		t.Skipf("integration: redis 不可用（REDIS_ADDR=%s）: %v", addr, err)
	}
	t.Cleanup(func() { _ = client.Close() })
	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("integration: FlushDB(db=%d): %v", realRedisDB, err)
	}
	return client
}

// TestRealRedis_SnapshotWrongType 钉住 v0.18.0 审计 P1-4 的真实平台前提：
// Lua 内的 redis.call('GET', hashKey) 会终止脚本并回传 WRONGTYPE（不会像
// MGET 那样把非 string 键吞成 nil）。GetOrLoad 必须把错误上抛、绝不回源
// 覆盖冲突键。
func TestRealRedis_SnapshotWrongType(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()

	loads := 0
	c := NewRedisCache[testUser](client, RedisConfig[testUser]{
		Prefix: "it:cache:wt:",
		TTL:    time.Hour,
		Logger: logx.Nop(),
		Source: func(context.Context, string) (*testUser, error) {
			loads++
			return &testUser{Name: "must-not-overwrite"}, nil
		},
	})
	fullKey := c.fullKey("entry")
	if err := client.HSet(ctx, fullKey, "field", "keep-me").Err(); err != nil {
		t.Fatalf("seed hash: %v", err)
	}

	_, err := c.GetOrLoad(ctx, "entry")
	if err == nil {
		t.Fatal("真实 Redis 的脚本内 GET 对 hash 键必须报 WRONGTYPE，不得当 miss")
	}
	if !strings.Contains(err.Error(), "WRONGTYPE") {
		t.Fatalf("错误应保留 WRONGTYPE 语义: %v", err)
	}
	if !strings.Contains(err.Error(), "cache snapshot") {
		t.Fatalf("错误应带 cache snapshot 上下文: %v", err)
	}
	if loads != 0 {
		t.Fatalf("冲突键不得进入回源路径（loads=%d）", loads)
	}

	// 冲突键原样保留：字段未被覆盖，类型仍是 hash。
	if got, herr := client.HGet(ctx, fullKey, "field").Result(); herr != nil || got != "keep-me" {
		t.Fatalf("hash 字段被破坏: got=%q err=%v", got, herr)
	}
	if typ, terr := client.Type(ctx, fullKey).Result(); terr != nil || typ != "hash" {
		t.Fatalf("条目键类型被改写: type=%q err=%v", typ, terr)
	}

	// 纯 Get 单键路径（GET 命令）对 WRONGTYPE 同样报错，两入口口径一致。
	if _, gerr := c.Get(ctx, "entry"); gerr == nil || !strings.Contains(gerr.Error(), "WRONGTYPE") {
		t.Fatalf("Get 单键路径同样不得吞 WRONGTYPE: %v", gerr)
	}
}

// TestRealRedis_GenerationGuard_NumericToken 钉住 v0.18.0 P1-3 的滚动升级
// 语义：新写者的 gen 是十进制数字 token，旧写者（≤v0.16.x）的 INCR 能成功
// 执行并改变 token；因此新读者比对不等、只**放弃回填**（安全方向），而不会
// 出现「SET 主值成功、INCR 失败 ⇒ gen 未 bump」的守卫盲区。
func TestRealRedis_GenerationGuard_NumericToken(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()

	const key = "entry"
	loads := 0
	var fullKey, genKey string
	c := NewRedisCache[testUser](client, RedisConfig[testUser]{
		Prefix: "it:cache:gen:",
		TTL:    time.Hour,
		Logger: logx.Nop(),
		// 旧写者替身：Source 执行期间用原生 client 做 SET entry stale + INCR gen。
		Source: func(sctx context.Context, _ string) (*testUser, error) {
			loads++
			if err := client.Set(sctx, fullKey, "stale", 0).Err(); err != nil {
				return nil, err
			}
			if err := client.Incr(sctx, genKey).Err(); err != nil {
				return nil, err
			}
			return &testUser{ID: 2, Name: "from-source"}, nil
		},
	})
	fullKey = c.fullKey(key)
	genKey = c.genKey(fullKey)

	// 1) 新写者 Set：世代 token 必须全数字，TTL 落在 (0, 2h]。
	if err := c.Set(ctx, key, &testUser{ID: 1, Name: "first"}); err != nil {
		t.Fatalf("Set: %v", err)
	}
	genValue, err := client.Get(ctx, genKey).Result()
	if err != nil {
		t.Fatalf("读取 gen: %v", err)
	}
	gen, perr := strconv.ParseUint(genValue, 10, 64)
	if perr != nil {
		t.Fatalf("世代 token 必须是十进制数字串（旧写者 INCR 依赖）: %q: %v", genValue, perr)
	}
	genPTTL, err := client.PTTL(ctx, genKey).Result()
	if err != nil {
		t.Fatalf("PTTL gen: %v", err)
	}
	if genPTTL <= 0 || genPTTL > 2*time.Hour {
		t.Fatalf("gen TTL 应在 (0, 2h]，got %v", genPTTL)
	}
	entryPTTL, err := client.PTTL(ctx, fullKey).Result()
	if err != nil {
		t.Fatalf("PTTL entry: %v", err)
	}
	if entryPTTL <= 0 || entryPTTL > 2*time.Hour {
		t.Fatalf("entry TTL 应在 (0, 2h]，got %v", entryPTTL)
	}

	// 2) 造 miss 但保留世代痕迹：只删条目键（模拟条目过期/被淘汰而 gen 仍在），
	//    这样 GetOrLoad 才会走「快照 → Source → 守卫回填」路径。
	if derr := client.Del(ctx, fullKey).Err(); derr != nil {
		t.Fatalf("Del entry: %v", derr)
	}

	got, err := c.GetOrLoad(ctx, key)
	if err != nil {
		t.Fatalf("GetOrLoad: %v", err)
	}
	if got == nil || got.Name != "from-source" {
		t.Fatalf("Source 的返回值应原样返回: got=%+v", got)
	}
	if loads != 1 {
		t.Fatalf("Source 应恰好执行一次（loads=%d）", loads)
	}

	// 3) 守卫放弃回填：旧写者写入的 "stale" 必须原样存活（Source 的值未覆盖）；
	//    INCR 成功证明 token 是数字形态（gen 前移 1）。
	raw, err := client.Get(ctx, fullKey).Result()
	if err != nil {
		t.Fatalf("读取 entry: %v", err)
	}
	if raw != "stale" {
		t.Fatalf("回填未被守卫放弃：entry=%q，want %q", raw, "stale")
	}
	genAfter, err := client.Get(ctx, genKey).Result()
	if err != nil {
		t.Fatalf("读取 gen after: %v", err)
	}
	if want := strconv.FormatUint(gen+1, 10); genAfter != want {
		t.Fatalf("旧写者的 INCR 应成功（数字 token）: gen=%q want=%q", genAfter, want)
	}
}

// TestRealRedis_MultiPartialSemantics 钉住平台假设：MULTI 只做入队/语法校验，
// EXEC 阶段某条命令的运行期错误**不回滚**已执行命令、也不中断后续命令。
//
// 这正是 v0.16 写者（MULTI: SET entry + INCR gen）在 v0.18 数字 token 之前的
// 守卫盲区来源：hex token 让 INCR 运行期失败，SET 已生效且 gen 未 bump，
// 守卫因此看不到这次写。v0.18 改为数字 token 后 INCR 成功，方向安全。
func TestRealRedis_MultiPartialSemantics(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()

	c := NewRedisCache[testUser](client, RedisConfig[testUser]{
		Prefix: "it:cache:multi:",
		TTL:    time.Hour,
		Logger: logx.Nop(),
	})
	fullKey := c.fullKey("entry")
	genKey := c.genKey(fullKey)

	// 手工把 gen 写成 hex（旧 token 形态），模拟滚动升级窗口。
	if err := client.Set(ctx, genKey, "abc", 0).Err(); err != nil {
		t.Fatalf("seed hex gen: %v", err)
	}

	pipe := client.TxPipeline()
	setCmd := pipe.Set(ctx, fullKey, "v1", 0)
	incrCmd := pipe.Incr(ctx, genKey)
	expireCmd := pipe.Expire(ctx, genKey, time.Hour)
	if _, err := pipe.Exec(ctx); err == nil {
		t.Fatal("INCR 非整数必须在 EXEC 返回错误（运行期错误）")
	}

	// EXEC 的逐命令结果：SET/EXPIRE 成功，只有 INCR 失败（无回滚）。
	if err := setCmd.Err(); err != nil {
		t.Fatalf("MULTI 内 SET 不应被 INCR 的运行期错误影响: %v", err)
	}
	if err := incrCmd.Err(); err == nil {
		t.Fatal("MULTI 内 INCR 对 hex 值应返回运行期错误")
	}
	if err := expireCmd.Err(); err != nil {
		t.Fatalf("INCR 失败后 EXPIRE 仍应执行: %v", err)
	}

	if raw, err := client.Get(ctx, fullKey).Result(); err != nil || raw != "v1" {
		t.Fatalf("SET 必须已生效（不回滚）: entry=%q err=%v", raw, err)
	}
	if gen, err := client.Get(ctx, genKey).Result(); err != nil || gen != "abc" {
		t.Fatalf("INCR 失败后 gen 应保持原值: gen=%q err=%v", gen, err)
	}
	if ttl, err := client.PTTL(ctx, genKey).Result(); err != nil || ttl <= 0 {
		t.Fatalf("EXPIRE 仍应生效（后续命令不中断）: pttl=%v err=%v", ttl, err)
	}
}

// realRedisFailPipeline 对指定键的 Eval 返回一条**未入队**的失败命令：其余
// 命令走真实 Redis 执行。真实平台上的 DEL+SET 脚本对任意类型都成功（见
// TestRealRedis_DelBatch_TypeConflictStillSucceeds），逐键失败只能在命令边界
// 注入；本替身让「其余键真的执行」这一点落在真实 Redis 上。
type realRedisFailPipeline struct {
	redis.Pipeliner
	failKey string
	failed  bool
}

func (p *realRedisFailPipeline) Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	if !p.failed && len(keys) > 0 && keys[0] == p.failKey {
		p.failed = true
		cmd := redis.NewCmd(ctx)
		cmd.SetErr(errors.New("WRONGTYPE Operation against a key holding the wrong kind of value"))
		return cmd
	}
	return p.Pipeliner.Eval(ctx, script, keys, args...)
}

type realRedisFailClient struct {
	redis.UniversalClient
	failKey string
}

func (c *realRedisFailClient) Pipeline() redis.Pipeliner {
	return &realRedisFailPipeline{Pipeliner: c.UniversalClient.Pipeline(), failKey: c.failKey}
}

// TestRealRedis_DelBatch_PartialAggregate 在真实 Redis 上验证 DelBatch 的
// 「部分成功可观测」：失败键的错误被逐条聚合、标注键名；同批其余键的命令
// 已在真实 Redis 上执行（非事务管道失败不回滚）。
func TestRealRedis_DelBatch_PartialAggregate(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()

	c := NewRedisCache[testUser](client, RedisConfig[testUser]{
		Prefix: "it:cache:delbatch:",
		TTL:    time.Hour,
		Logger: logx.Nop(),
	})
	if err := c.Set(ctx, "good", &testUser{ID: 1}); err != nil {
		t.Fatalf("Set good: %v", err)
	}
	badKey := c.fullKey("bad")
	if err := client.HSet(ctx, badKey, "field", "keep").Err(); err != nil {
		t.Fatalf("seed bad hash: %v", err)
	}

	failing := NewRedisCache[testUser](&realRedisFailClient{
		UniversalClient: client,
		failKey:         badKey,
	}, RedisConfig[testUser]{Prefix: "it:cache:delbatch:", TTL: time.Hour, Logger: logx.Nop()})

	err := failing.DelBatch(ctx, "good", "bad")
	if err == nil {
		t.Fatal("部分失败必须返回非 nil 错误")
	}
	if !strings.Contains(err.Error(), "WRONGTYPE") {
		t.Fatalf("聚合错误应保留命令错误: %v", err)
	}
	if !strings.Contains(err.Error(), badKey) {
		t.Fatalf("聚合错误应标注失败键名 %q: %v", badKey, err)
	}
	if strings.Contains(err.Error(), c.fullKey("good")) {
		t.Fatalf("成功键不应出现在错误里: %v", err)
	}

	// 部分成功：正常键的命令已在真实 Redis 上执行并删除。
	if n, eerr := client.Exists(ctx, c.fullKey("good")).Result(); eerr != nil || n != 0 {
		t.Fatalf("正常键应已删除（真实 Redis 非事务管道不回滚）: exists=%d err=%v", n, eerr)
	}
	// 注入失败的键命令未入队：冲突 hash 原样保留。
	if typ, terr := client.Type(ctx, badKey).Result(); terr != nil || typ != "hash" {
		t.Fatalf("失败键不应被触碰: type=%q err=%v", typ, terr)
	}
}

// TestRealRedis_DelBatch_TypeConflictStillSucceeds 钉住真实平台的类型语义：
// 删除脚本是 DEL(entry) + SET(gen)，两者都不受键类型限制——hash/其他类型
// 占用条目键与世代键时，DelBatch 仍整体成功。这是上一个用例「只能命令边界
// 注入失败」的前提锚点（miniredis 行为一致，此处用真实 Redis 复核）。
func TestRealRedis_DelBatch_TypeConflictStillSucceeds(t *testing.T) {
	client := newRealRedisClient(t)
	ctx := context.Background()

	c := NewRedisCache[testUser](client, RedisConfig[testUser]{
		Prefix: "it:cache:delbatch:",
		TTL:    time.Hour,
		Logger: logx.Nop(),
	})
	fullKey := c.fullKey("h")
	genKey := c.genKey(fullKey)
	if err := client.HSet(ctx, fullKey, "field", "v").Err(); err != nil {
		t.Fatalf("seed entry hash: %v", err)
	}
	if err := client.HSet(ctx, genKey, "field", "v").Err(); err != nil {
		t.Fatalf("seed gen hash: %v", err)
	}

	if err := c.DelBatch(ctx, "h"); err != nil {
		t.Fatalf("真实 Redis 上 DEL+SET 脚本对类型冲突键不应报错: %v", err)
	}
	if n, err := client.Exists(ctx, fullKey).Result(); err != nil || n != 0 {
		t.Fatalf("冲突条目键应被 DEL 删除: exists=%d err=%v", n, err)
	}
	if typ, err := client.Type(ctx, genKey).Result(); err != nil || typ != "string" {
		t.Fatalf("世代键应被 SET 覆盖为 string: type=%q err=%v", typ, err)
	}
	if ttl, err := client.PTTL(ctx, genKey).Result(); err != nil || ttl <= 0 {
		t.Fatalf("世代键应带 genTTL: pttl=%v err=%v", ttl, err)
	}
}
