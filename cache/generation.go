package cache

import (
	"context"
	"strings"
	"time"

	"github.com/oekit/logx"
	"github.com/oekit/pkg/contextx"
	pkgerrors "github.com/oekit/pkg/errors"
	stringx "github.com/oekit/pkg/stringx"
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
//   - GetOrLoad 在 miss 时用**一次 MGET [entry, gen]** 取回条目值与世代的
//     同一时刻快照（v0.17.0 深度审计 P1-1）。此前是 entry GET 之后再 gen
//     GET 两次串行读：写落在两读之间时 genBefore 读到的是**写后**的新
//     token，Source 返回旧值后回填比对通过 ⇒ 旧值覆盖新值（TOCTOU）。
//     快照里条目已存在直接按命中返回，miss 路径由 2 次串行 GET 降为 1 RTT。
//   - 回填（值/null marker）经 Lua 比对 token：gen 未变才 SET，变了整笔
//     放弃（放弃是安全的：说明失效刚发生，下一次读重新回源拿新值，自愈）。
//
// 世代值形态（v0.17.0 深度审计 P2-1）：每次写 bump 一个 crypto/rand 随机
// 十六进制 token（16 字节），不再是 INCR 自增计数——计数在 gen 键过期后
// 从 1 重计，与过期前捕获的「1」可能假相等；随机 token 不存在重置可复现
// 形态，128 位碰撞概率可忽略。genTTL 同时从 48h 降到 10min（见常量注释）：
// 短 TTL 高基数缓存不再为每次写续期一个 48h 键（存储放大）。
//
// 升级说明（v0.17.0 breaking 窗口，无数据迁移）：gen 键名形态与值语义都
// 变了——旧形态（自增计数 + 48h TTL，tagged Prefix 下还是跨 slot 形态）的
// gen 键不迁移、不清理，按各自原 TTL 自然过期。滚动升级期间新旧 gen 键
// 共存时：新读者对旧写者留下的计数取值只做「不等」比对 ⇒ 回填多放弃
// （安全方向），不会假放行；反过来旧版本写者对已切换为 token 形态的 gen
// 键执行 INCR 会收到整数解析错误（MULTI 内主值 SET 仍生效，旧写者调用方
// 会短暂看到一条写错误）——本版按 breaking 窗口直接统一切换，建议整批
// 升级而非长时间混跑。
//
// 守卫强度前提（修订）：本守卫以「Source 时长 < genTTL（10min）」为前提——
// 若一次在途 Source 跨过 genTTL 且期间发生过写，写标记可能已过期，回填
// 比对「空 == 空」会假放行。装饰器路径被 pkg/cache singleflight 的 30s
// 共享回源上界封住（30s ≪ 10min）；裸用路径请保持 Source 短于 genTTL。
// 与 LocalCache 的单调 genSeq 相比仍有「Source 有界」前提，但已消除计数
// 重置碰撞与 48h 存储放大。
//
// 开销：命中路径 +0 RTT（GetOrLoad 的 MGET 同时承担原 GET）；miss 路径
// 1 次 MGET（原为 GET + GET 两次串行）；写路径主写与 bump 同一脚本，
// 不增加 RTT。
const (
	genKeyPrefix = "gen:{"
	genKeySuffix = "}"

	// genTokenBytes 世代 token 的随机字节数（十六进制编码后 32 字符，
	// 128 位熵——两次 bump 相等、或与过期前快照相等的概率可忽略）。
	genTokenBytes = 16

	// genTTL 世代键存活时长。语义上只需覆盖「一次在途 Source 的时长 +
	// 余量」：pkg/cache singleflight 的共享回源上界是 30s，取 10min
	// （20×）留足慢 Source/网络抖动的余量；过期是良性方向——随机 token
	// 不会因过期重置而与旧快照假相等，只会让跨过 genTTL 的病理级长
	// Source 回填被放弃（安全）。对比 v0.16 的 48h：短 TTL 高基数缓存
	// 不再为每次写持久化一个 48h 键。
	genTTL = 10 * time.Minute
)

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

// genKey 返回条目键 fullKey 的世代键，构造规则保证 Cluster 下与条目键
// **同一 slot**：
//
//   - fullKey 自带有效 hash tag T（如 "{tenant}:app:user:1"）：
//     gen:{T}:<fullKey>。注入的前缀 tag 恒为 T；fullKey 原样内嵌，不同条目
//     键（哪怕共享 T）不会共享世代键。
//   - fullKey 无 tag（如 "svc:user:1"）：gen:{<fullKey>}。整串作为 tag，
//     与原形态一致，slot 与条目键相同。
//
// 历史形态 gen:{<fullKey>} 对未带 tag 的键仍然成立；带 tag 的键此前生成
// gen:{{tenant}:app:user:1}，Redis 取到的 tag 是 "{tenant"（首个 '{' 到
// 首个 '}'），与条目键的 "tenant" 不同 slot——这是 P1-2 的跨 slot 根因。
//
// 边界：Redis hash-tag 语法下，fullKey 含 '}' 但不构成有效 tag（如 "a}b"、
// "a{}b"）时，没有任何字符串能包出「tag == fullKey」的键，本函数退化为
// gen:{<fullKey>}；此类键在 Cluster 下可能跨 slot（脚本由服务端以
// CROSSSLOT 拒绝，单机/主从不受影响）。Prefix/键请勿使用不平衡的 '}'。
func (c *RedisCache[T]) genKey(fullKey string) string {
	if tag, ok := hashTag(fullKey); ok {
		return genKeyPrefix + tag + genKeySuffix + ":" + fullKey
	}
	return genKeyPrefix + fullKey + genKeySuffix
}

// newGenerationToken 生成一次写 bump 用的随机世代 token。
func newGenerationToken() (string, error) {
	return stringx.RandomToken(genTokenBytes, stringx.TokenHex)
}

// setEntryWithGeneration 原子写入条目并推进世代（单 Lua 脚本，1 RTT）。
func (c *RedisCache[T]) setEntryWithGeneration(ctx context.Context, fullKey string, data []byte, ttl time.Duration) error {
	token, err := newGenerationToken()
	if err != nil {
		return pkgerrors.Wrapf(err, "cache generation token")
	}
	return setWithGeneration.Run(ctx, c.client,
		[]string{fullKey, c.genKey(fullKey)},
		data, ttlMillis(ttl), token, ttlMillis(genTTL),
	).Err()
}

// delEntryWithGeneration 原子删除条目并推进世代（单 Lua 脚本，1 RTT）。
func (c *RedisCache[T]) delEntryWithGeneration(ctx context.Context, fullKey string) error {
	token, err := newGenerationToken()
	if err != nil {
		return pkgerrors.Wrapf(err, "cache generation token")
	}
	return delWithGeneration.Run(ctx, c.client,
		[]string{fullKey, c.genKey(fullKey)},
		token, ttlMillis(genTTL),
	).Err()
}

// backfillGuarded 世代守卫回填：gen 未变才写。失败只记日志不阻断（回填
// best-effort 契约，pkg/cache「回填 vs 写后失效」条款的 Redis 面兑现）。
func (c *RedisCache[T]) backfillGuarded(ctx context.Context, fullKey, genBefore, data string, ttl time.Duration) {
	ctx = contextx.OrBackground(ctx)
	err := backfillIfUnchanged.Run(ctx, c.client,
		[]string{c.genKey(fullKey), fullKey},
		genBefore, data, ttlMillis(ttl),
	).Err()
	if err != nil {
		c.log.Error("guarded backfill error", "key", fullKey, logx.ErrKey, err)
	}
}
