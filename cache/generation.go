package cache

import (
	"context"
	"time"

	"github.com/oekit/logx"
	"github.com/oekit/pkg/contextx"
	"github.com/redis/go-redis/v9"
)

// 写后失效 vs 在途回源（data#357，与 pkg/cache LocalCache #200 同一契约的
// Redis 面实现）：GetOrLoad 回填的**旧值**不得穿越写后失效存活。
//
// 竞态原形态：读者 miss（键不存在）→ Source 执行期间并发 Del（写后失效，
// 此时键本就不在、DEL 是 no-op）→ 读者回填 SET 旧值 → 旧值存活整个回填
// TTL（缺省 24h）。DEL 对「不存在」的键不留任何痕迹，回填无从得知发生过
// 失效——修复必须给失效留下**代数痕迹**：
//
//   - Del/DelBatch/Set/SetWithTTL（一切写面）同管道 bump 世代键 gen:{key}
//     （INCR + EXPIRE，1 次 RTT）；
//   - GetOrLoad 在 miss 后、Source 前捕获 genBefore（1 次 GET，仅 miss
//     路径——命中路径零额外开销）；
//   - 回填（值/null marker）经 Lua 代数比对：gen 未变才 SET，变了整笔放弃
//     （放弃是安全的：说明失效刚发生，下一次读重新回源拿新值，自愈）。
//
// 与 LocalCache #200 的世代守卫语义对齐：守卫的是「失效之后不被在途回源
// 击穿」，不阻止 Source 结果返回给调用方（调用方拿到的是 Source 真实产物，
// 只是不再污染缓存）。世代键 TTL（genTTL）内过期属良性：genBefore 与当前
// 值比对不等即放弃，下次读重新回源。
//
// 守卫强度前提（2026-12-02 第七轮审计·数据族 Lane-2 P3-13 补档）：本守卫以
// 「Source 时长 ≪ genTTL」为前提——世代值是**重置可复现**的计数（gen 键
// 过期后 INCR 从 1 重计），不像 LocalCache 的全局单调 genSeq 永不复用。
// 理论假放行形态：在途回源的 genBefore（过期前捕获）恰逢过期后新 Del 重建
// 出相同计数值时比对相等 ⇒ 旧值灌回。该形态要求 Source 存活 ≈ genTTL
// （48h）且过期后恰好只发生一次写——装饰器路径被 pkg/cache singleflight 的
// 30s 共享回源上界封住（30s ≪ 48h），裸用路径下 48h 级 hung source 属病理
// 形态，概率趋零非零。故与 LocalCache 守卫强度**非严格等价**（LocalCache
// 用永不复用的单调序列封死同类碰撞）。要消除需把 bump 改 (INCR, SETNX
// 时间戳) 二元组并同步改比对 Lua——成本覆盖全部写路径热区与一次脚本改版
// （滚动升级期新旧世代值格式并存还会引入方向安全的假放弃噪声），收益仅抹
// 掉趋零概率窗口，判不划算，以注释前提代替（裁决：注释档）。
//
// 开销：命中路径 +0 RTT；miss 路径 +1 GET；写路径（Del/Set 族）世代 bump
// 与主操作同管道（不增加 RTT）。
const (
	genKeyPrefix = "gen:{"
	genKeySuffix = "}"
	// genTTL 覆盖缺省回填 TTL 24h；过期属良性（比对不等即放弃），前提是
	// 「Source 时长 ≪ genTTL」（见上方守卫强度前提注释）。
	genTTL = 48 * time.Hour
)

// backfillIfUnchanged Lua：KEYS[1]=世代键 KEYS[2]=条目键；
// ARGV[1]=genBefore ARGV[2]=待写值 ARGV[3]=PX 毫秒。
// 世代缺失（GET 返回 false）按空串参与比对——与捕获侧 redis.Nil→"" 同口径。
var backfillIfUnchanged = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
if cur == false then cur = '' end
if cur ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[2], ARGV[2], 'PX', ARGV[3])
return 1
`)

// genKey 世代键（gen:{fullKey}——大括号保证集群下与条目键同 slot）。
func (c *RedisCache[T]) genKey(fullKey string) string {
	return genKeyPrefix + fullKey + genKeySuffix
}

// bumpGeneration 推进键的失效代数（写面统一入口，与主操作同管道调用）。
func (c *RedisCache[T]) bumpGeneration(pipe redis.Pipeliner, fullKey string) {
	gk := c.genKey(fullKey)
	pipe.Incr(context.Background(), gk) // pipe 自带 ctx 口径，OrBackground 已在调用方归一
	pipe.Expire(context.Background(), gk, genTTL)
}

// generationBefore 捕获 miss 时刻的代数快照（仅 GetOrLoad miss 路径调用；
// 读失败不阻断回源——回填比对时拿不到同样快照会放弃，安全方向）。
func (c *RedisCache[T]) generationBefore(ctx context.Context, fullKey string) string {
	ctx = contextx.OrBackground(ctx)
	val, err := c.client.Get(ctx, c.genKey(fullKey)).Result()
	if err != nil {
		return "" // redis.Nil 或瞬时故障：按空代数参与比对
	}
	return val
}

// backfillGuarded 代数守卫回填：gen 未变才写。失败只记日志不阻断（回填
// best-effort 契约，pkg/cache「回填 vs 写后失效」条款的 Redis 面兑现）。
func (c *RedisCache[T]) backfillGuarded(ctx context.Context, fullKey, genBefore, data string, ttl time.Duration) {
	ctx = contextx.OrBackground(ctx)
	err := backfillIfUnchanged.Run(ctx, c.client,
		[]string{c.genKey(fullKey), fullKey},
		genBefore, data, ttl.Milliseconds(),
	).Err()
	if err != nil {
		c.log.Error("guarded backfill error", "key", fullKey, logx.ErrKey, err)
	}
}
