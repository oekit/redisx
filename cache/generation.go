package cache

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"strconv"
	"strings"
	"time"

	"github.com/oekit/logx"
	"github.com/oekit/pkg/contextx"
	pkgerrors "github.com/oekit/pkg/errors"
	"github.com/oekit/redisx/internal/redisslot"
	ttlutil "github.com/oekit/redisx/internal/ttl"
	"github.com/redis/go-redis/v9"
)

// 写后失效 vs 在途回源（data#357，与 pkg/cache LocalCache #200 同一契约的
// Redis 面实现）：GetOrLoad 回填的**旧值**不得穿越写后失效存活。
//
// 竞态原形态：读者 miss（键不存在）→ Source 执行期间并发 Del（写后失效，
// 此时键本就不在、DEL 是 no-op）→ 读者回填 SET 旧值 → 旧值存活整个回填
// TTL（缺省 24h）。DEL 对「不存在」的键不留任何痕迹，回填无从得知发生过
// 失效——修复必须给失效留下**世代痕迹**：
//
//   - Del/DelBatch/Set/SetWithTTL/SetRaw（一切写面）按键一个 Lua 脚本：
//     主写（SET/DEL）与世代 bump（SET gen <随机 token> PX <genTTL>）在同一次
//     脚本执行内原子完成。**不用 MULTI/TxPipeline**（v0.17.0 深度审计
//     P1-2）：Cluster 下 MULTI 要求全部键同 slot，带 hash-tag 的 Prefix
//     （如 "{tenant}:app:"）与历史 gen 键 {fullKey} 的内层 tag 不同 slot，
//     单键 Set 也会被客户端直接拒绝；DelBatch 的 N 条目 + N gen 键更是必然
//     ErrCrossSlot。批量删除走**非事务 Pipeline**，go-redis 对 Cluster 按
//     slot 路由（同 slot 同批、跨 slot 自动分组）。
//   - GetOrLoad 在 miss 时用**一次同 slot 双键 Lua 脚本**取回条目值与世代
//     的同一时刻快照（v0.18.0 深度审计 P1-4 修订，替代 v0.17.0 的 MGET）：
//     MGET 对非 string 键返回 nil（Redis 与 miniredis 一致），会把与缓存值
//     类型冲突的 hash/list（WRONGTYPE）静默当成 miss，随后 SET 覆盖并破坏
//     数据；`redis.call('GET', ...)` 的错误直接终止脚本并回传 WRONGTYPE，
//     由调用方上抛，冲突键绝不进回填路径。快照内值/世代仍取自同一时刻
//     （脚本单线程执行），miss 路径同样只有 1 RTT。
//   - 回填（值/null marker）经 Lua 比对 token：gen 未变才 SET，变了整笔
//     放弃（放弃是安全的：说明失效刚发生，下一次读重新回源拿新值，自愈）。
//
// Cluster slot 安全（v0.18.0 深度审计 P1-1）：守卫脚本要原子访问「条目键 +
// 世代键」两个键，Cluster 要求两键同 slot。genKey 的字符串构造只对**可镜像**
// 键成立（判据见 genKey godoc）：含 '}' 却没有有效 hash tag（空键、空 tag
// "auth{}:u1"、游离 '}' "a}b"、"x{}{y}" 等）时，任何包装都无法让 gen 键与
// 条目键同 slot。分片形态（redis.ClusterClient/*redis.Ring，经
// redisslot.IsSharded 判定）下运行期实算 SameSlot：可镜像键走守卫脚本，
// 不可镜像键**降级为无守卫单键路径**（单 GET 快照 / 单键 SET / 单键 DEL），
// 守卫/降级路径绝不把跨 slot 的多键命令发出去（CROSSSLOT 从「运行期报错」
// 降级为「守卫失效」，与单机语义对齐）；每实例一次性 Warn 提示改 key 形态。
// 非分片形态行为与旧版完全一致（不降级）。
//
// 世代值形态（v0.17.0 审计 P2-1，v0.18.0 审计 P1-3 修订）：每次写 bump 一个
// crypto/rand 随机 token，编码为**十进制数字串**（8 字节随机数取低 56 位、
// |1 保证非零，≤17 位，见 newGenerationToken），不再是 INCR 自增计数——
// 计数在 gen 键过期后从 1 重计，与过期前捕获的「1」可能假相等；随机 token
// 不存在重置可复现形态，56 位碰撞概率可忽略。改为十进制是为滚动升级期的
// 旧写者（≤v0.16.x）兼容：旧代码对未打 tag 的键在 gen 键上做 INCR，十六进制
// token 会让 INCR 运行期报错（旧写者在 MULTI 内主值 SET 不回滚、gen 不 bump
// ⇒ 守卫盲区）；十进制随机数让旧 INCR 成功 +1，新读者比对不等 ⇒ 失效方向
// 安全（多放弃而非假放行）。**带 tag 的 Prefix 下新旧 gen 键名分叉（旧
// gen:{<fullKey>} vs 新 gen:{<tag>}:<fullKey>）仍是盲区**：旧写者 bump 的是
// 另一个键，新读者看不到——此类部署必须整批升级，不要长时间混跑。
//
// 守卫强度前提（修订）：本守卫以「Source 时长 < genTTL（1h）」为前提——
// 若一次在途 Source 跨过 genTTL 且期间发生过写，写标记可能已过期，回填
// 比对「空 == 空」会假放行。装饰器路径被 pkg/cache singleflight 的 30s
// 共享回源上界封住（30s ≪ 1h）；裸用路径请保持 Source 短于 genTTL。
// 与 LocalCache 的单调 genSeq 相比仍有「Source 有界」前提，但已消除计数
// 重置碰撞与 48h 存储放大。
//
// 开销：命中路径 +0 RTT（GetOrLoad 的快照脚本同时承担原 GET）；miss 路径
// 1 次快照脚本；写路径主写与 bump 同一脚本，不增加 RTT。
const (
	genKeyPrefix = "gen:{"
	genKeySuffix = "}"

	// genTokenBytes 世代 token 的随机字节数：8 字节（64 位），取低 56 位后
	// 十进制编码 ≤17 位。
	genTokenBytes = 8

	// genTokenMask 取随机数低 56 位：2^56-1，十进制 17 位（72057594037927935），
	// 远离 int64 上限，旧写者的 INCR 不会溢出。
	genTokenMask = 1<<56 - 1

	// genTTL 世代键存活时长（1h）。语义上只需覆盖「一次在途 Source 的时长 +
	// 余量」：pkg/cache singleflight 的共享回源上界是 30s，1h（120×）留足
	// 慢 Source/网络抖动的余量；v0.17.0 曾取 10min（20×），把「空==空」
	// 假放行窗口抬到可测级——裸 Source 跨过 10min 的病理级慢回源即可触发，
	// 1h 把同一病态概率压回可忽略量级（v0.18.0 审计 P2-5）。过期是良性
	// 方向——随机 token 不会因过期重置而与旧快照假相等，只会让跨过 genTTL
	// 的病理级长 Source 回填被放弃（安全）。每活跃 key 一个 1h 键的存储
	// 放大仍可接受（对比 v0.16 的 48h）。
	genTTL = time.Hour
)

// snapshotPairSource Lua：KEYS[1]=条目键 KEYS[2]=世代键。同一脚本内两条
// GET 取得同一时刻快照（P1-4）：MGET 对非 string 键返回 nil，会把类型冲突
// 静默当成 miss 并覆盖；redis.call 的错误会终止脚本并回传 WRONGTYPE，由
// 调用方上抛（Redis 脚本错误不回滚已执行命令，但本脚本在 GET 处即失败，
// 未产生任何写）。缺失键的 GET 返回 Lua false，数组里对应 nil。
const snapshotPairSource = `
local v = redis.call('GET', KEYS[1])
local g = redis.call('GET', KEYS[2])
return {v, g}
`

// backfillIfUnchanged Lua：KEYS[1]=世代键 KEYS[2]=条目键；
// ARGV[1]=genBefore ARGV[2]=待写值 ARGV[3]=PX 毫秒。
// 世代缺失（GET 返回 false）按空串参与比对——与捕获侧 redis.Nil→"" 同口径。
const backfillIfUnchangedSource = `
local cur = redis.call('GET', KEYS[1])
if cur == false then cur = '' end
if cur ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[2], ARGV[2], 'PX', ARGV[3])
return 1
`

// setWithGenerationSource Lua：KEYS[1]=条目键 KEYS[2]=世代键；
// ARGV[1]=值 ARGV[2]=条目 TTL 毫秒 ARGV[3]=世代 token ARGV[4]=genTTL 毫秒。
// 主写与 bump 同一脚本 ⇒ 原子（替代原 MULTI/TxPipeline，Cluster 下不跨
// slot：两个键由 genKey 推导保证同 hash tag）。
const setWithGenerationSource = `
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
redis.call('SET', KEYS[2], ARGV[3], 'PX', ARGV[4])
return 1
`

// delWithGenerationSource Lua：KEYS[1]=条目键 KEYS[2]=世代键；
// ARGV[1]=世代 token ARGV[2]=genTTL 毫秒。DEL 与 bump 原子（同 slot）。
const delWithGenerationSource = `
redis.call('DEL', KEYS[1])
redis.call('SET', KEYS[2], ARGV[1], 'PX', ARGV[2])
return 1
`

var (
	snapshotPair        = redis.NewScript(snapshotPairSource)
	backfillIfUnchanged = redis.NewScript(backfillIfUnchangedSource)
	setWithGeneration   = redis.NewScript(setWithGenerationSource)
	delWithGeneration   = redis.NewScript(delWithGenerationSource)
)

// hashTag 复刻 Redis Cluster 的 hash-tag 解析：首个 '{' 之后、其后的首个
// '}' 之前的内容；空 tag（"{}"）或没有闭合时不构成 tag（Redis 对空 tag
// 回退为整键哈希，语义与 go-redis internal/hashtag 一致）。
func hashTag(key string) (string, bool) {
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

// genKey 返回条目键 fullKey 的世代键，构造规则对**可镜像键**保证 Cluster
// 下与条目键**同一 slot**：
//
//   - fullKey 自带有效 hash tag T（如 "{tenant}:app:user:1"）：
//     gen:{T}:<fullKey>。注入的前缀 tag 恒为 T；fullKey 原样内嵌，不同条目
//     键（哪怕共享 T）不会共享世代键。
//   - fullKey 无 tag（如 "svc:user:1"）：gen:{<fullKey>}。整串作为 tag，
//     与原形态一致，slot 与条目键相同。
//
// 可镜像判据（v0.18.0 审计 P1-1 澄清）：非空 hash tag，或**不含 '}'**
// （无 '{' 或只有不平衡 '{' 都可以——gen:{<fullKey>} 末尾追加的 '}' 使 tag
// 内容恰好等于 fullKey 的全字节，从而同 slot）。**不可镜像**形态（无法用
// 任何字符串包装出「tag == fullKey」）：
//
//   - 空键 fullKey == ""：gen:{} 是空 tag，服务端回退整键哈希，跨 slot；
//   - 含 '}' 但无有效 tag：空 tag "{...}" 如 "auth{}:u1"、"x{}{y}"，
//     或首次 '{' 之后无闭合的游离 '}' 如 "a}b"——首个 '{'（若有）与其后
//     首个 '}' 之间的内容不等于 fullKey 本身。
//
// 历史形态 gen:{<fullKey>} 对未带 tag 的键仍然成立；带 tag 的键此前生成
// gen:{{tenant}:app:user:1}，Redis 取到的 tag 是 "{tenant"（首个 '{' 到
// 首个 '}'），与条目键的 "tenant" 不同 slot——这是 P1-2 的跨 slot 根因。
//
// 边界处理（v0.18.0 P1-1）：分片形态下调用方（generationMirrorable）用
// redisslot.SameSlot **运行期实算**，不可镜像键降级为无守卫单键路径（单
// GET/SET/DEL），绝不发出跨 slot 的多键命令；文档旧注释「请勿使用不平衡的
// '}'」表述不准确——真正不可镜像的是**含 '}' 且无有效 tag**（含空 tag，
// 不平衡的 '{' 且无 '}' 反而可镜像）。Cluster 部署请把键改成可镜像形态
// （推荐非空 hash tag），否则失效守卫对该键不生效。
func (c *RedisCache[T]) genKey(fullKey string) string {
	if tag, ok := hashTag(fullKey); ok {
		return genKeyPrefix + tag + genKeySuffix + ":" + fullKey
	}
	return genKeyPrefix + fullKey + genKeySuffix
}

// generationMirrorable 报告 fullKey 的条目键与世代键能否在 Cluster hash-tag
// 语义下落到同一 slot（判据见 genKey godoc）。非分片形态恒 true——单机/
// 哨兵/主从不要求多键同 slot，不应触发降级路径。
func (c *RedisCache[T]) generationMirrorable(fullKey string) bool {
	if !c.sharded {
		return true
	}
	return redisslot.SameSlot(fullKey, c.genKey(fullKey))
}

// warnGenerationDegraded 每实例一次性 Warn（sync.Once）：不可镜像键的降级
// 是静默的守卫失效（回填无守卫、写不推进世代），必须留一条可发现的告警，
// 同时避免每键/每请求刷屏。
func (c *RedisCache[T]) warnGenerationDegraded() {
	c.degradedWarn.Do(func() {
		c.log.Warn("cache: 存在不可镜像键（空键或含 '}' 且无有效 hash tag），Cluster 下世代守卫降级为无守卫单键路径；请改用可镜像 key 形态（非空 hash tag 或不含 '}'），详见包文档")
	})
}

// newGenerationToken 生成一次写 bump 用的随机世代 token：crypto/rand 8
// 字节，取低 56 位，`|1` 保证非零，十进制数字串（≤17 位）。十进制形态是
// 滚动升级兼容决策（v0.18.0 P1-3）：旧写者（≤v0.16.x）在未打 tag 的 gen
// 键上做 INCR，数字串让 INCR 成功 +1，新读者比对恒不等（安全方向）；十六
// 进制会把旧写者的 INCR 变成运行期错误（MULTI 不回滚 ⇒ 主值生效、gen
// 不 bump ⇒ 守卫盲区）。
func newGenerationToken() (string, error) {
	var b [genTokenBytes]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	n := (binary.BigEndian.Uint64(b[:]) & genTokenMask) | 1
	return strconv.FormatUint(n, 10), nil
}

// setEntry 按 key 形态路由写入口：可镜像键走「主写 + 世代 bump」原子脚本，
// 不可镜像键在分片形态下降级为无守卫单键 SET（绝不跨 slot）。
func (c *RedisCache[T]) setEntry(ctx context.Context, fullKey string, data []byte, ttl time.Duration) error {
	if !c.generationMirrorable(fullKey) {
		c.warnGenerationDegraded()
		return c.setEntryUnguarded(ctx, fullKey, data, ttl)
	}
	return c.setEntryWithGeneration(ctx, fullKey, data, ttl)
}

// setEntryWithGeneration 原子写入条目并推进世代（单 Lua 脚本，1 RTT）。
func (c *RedisCache[T]) setEntryWithGeneration(ctx context.Context, fullKey string, data []byte, ttl time.Duration) error {
	token, err := newGenerationToken()
	if err != nil {
		return pkgerrors.Wrapf(err, "cache generation token")
	}
	return setWithGeneration.Run(ctx, c.client,
		[]string{fullKey, c.genKey(fullKey)},
		data, ttlutil.Millis(ttl), token, ttlutil.Millis(genTTL),
	).Err()
}

// setEntryUnguarded 是无世代守卫的单键写（分片形态下不可镜像键的降级
// 路径）：不触碰世代键，因此不产生跨 slot 命令。失效守卫对该键不生效，
// 由实例级一次性告警提示改 key 形态。
func (c *RedisCache[T]) setEntryUnguarded(ctx context.Context, fullKey string, data []byte, ttl time.Duration) error {
	if err := c.client.Set(ctx, fullKey, data, ttl).Err(); err != nil {
		return pkgerrors.Wrapf(err, "cache set")
	}
	return nil
}

// delEntry 按 key 形态路由删除：可镜像键走「DEL + 世代 bump」原子脚本，
// 不可镜像键在分片形态下降级为单键 DEL。
func (c *RedisCache[T]) delEntry(ctx context.Context, fullKey string) error {
	if !c.generationMirrorable(fullKey) {
		c.warnGenerationDegraded()
		return c.client.Del(ctx, fullKey).Err()
	}
	return c.delEntryWithGeneration(ctx, fullKey)
}

// delEntryWithGeneration 原子删除条目并推进世代（单 Lua 脚本，1 RTT）。
func (c *RedisCache[T]) delEntryWithGeneration(ctx context.Context, fullKey string) error {
	token, err := newGenerationToken()
	if err != nil {
		return pkgerrors.Wrapf(err, "cache generation token")
	}
	return delWithGeneration.Run(ctx, c.client,
		[]string{fullKey, c.genKey(fullKey)},
		token, ttlutil.Millis(genTTL),
	).Err()
}

// backfillGuarded 世代守卫回填：gen 未变才写。失败只记日志不阻断（回填
// best-effort 契约，pkg/cache「回填 vs 写后失效」条款的 Redis 面兑现）。
func (c *RedisCache[T]) backfillGuarded(ctx context.Context, fullKey, genBefore, data string, ttl time.Duration) {
	ctx = contextx.OrBackground(ctx)
	err := backfillIfUnchanged.Run(ctx, c.client,
		[]string{c.genKey(fullKey), fullKey},
		genBefore, data, ttlutil.Millis(ttl),
	).Err()
	if err != nil {
		c.log.Error("guarded backfill error", "key", fullKey, logx.ErrKey, err)
	}
}

// backfillUnguarded 是无守卫回填（分片形态下不可镜像键的降级路径）：直接
// SET 条目，不经世代比对、不触碰世代键。失败仍只记日志（回填 best-effort
// 契约与守卫路径一致）。
func (c *RedisCache[T]) backfillUnguarded(ctx context.Context, fullKey, data string, ttl time.Duration) {
	ctx = contextx.OrBackground(ctx)
	if err := c.client.Set(ctx, fullKey, data, ttl).Err(); err != nil {
		c.log.Error("unguarded backfill error", "key", fullKey, logx.ErrKey, err)
	}
}
