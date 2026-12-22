package redisx

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/oekit/pkg/contextx"
	"github.com/oekit/redisx/internal/redisslot"
)

// Pipeline 是 redis.Pipeliner 的键前缀代理：管道上排队的命令与单发命令同口径，
// 所有键经 convertKey 应用 key 前缀。
//
// 为什么需要（redisx#79）：此前 Pipeline()/TxPipeline() 直接返回裸
// redis.Pipeliner，管道命令不经 convertKey —— 配了 key 前缀的部署里，
// 同一逻辑键在「管道」与「单发」两条路径落到不同物理键（缓存击穿、计数分裂、
// 锁不住该锁的键），且两边各自自洽、静默无报错。键转换是 Client 的既有承诺，
// 管道不该是例外。
//
// 覆盖面：与 Client 单发封装一一对应的全部键命令（string/key/hash/list/set/
// zset/Lua/Publish）。未覆盖的命令（MGet、Geo、Stream…）不会静默漏前缀——
// 本类型不暴露它们（编译期即拦截）；需要时用 Raw() 拿底层裸 Pipeliner
// （不做键转换，键名请自行处理），或在本仓补一层封装。
//
// 非事务语义（redisx#248）：go-redis 的 Pipeline **不是 MULTI/EXEC 事务**——
// 它只是把多条命令并成一次网络往返，服务端仍**逐条独立执行**：
//   - 无 all-or-nothing：管道中某条命令命令级失败（OOM / maxmemory 逐出 /
//     WRONGTYPE…）**不中断**后续命令，其余命令照常执行；
//   - 无回滚：Exec 返回错误时**已执行的命令不回滚**，效果原样留存；
//   - 因此 Exec/ExecChecked 全绿只代表「每条命令的回复非错误」，不构成
//     原子性承诺——跨多键的不变量（A 写成功则 B 必写 / 加减两键必须同涨）
//     不得押注在管道整体上。
//
// 真需要原子性时走 Lua 治本（本类型的 Eval/EvalSha 直通单脚本原子执行）：
// 先例见 timertask/redis 回投路径（timertask#150/#157）——「先回投成功再摘
// 租约」不能靠同一条 pipeline 的命令顺序实现，ZAdd 命令级失败而 ZRem 照常
// 执行会让任务两边俱失且不进死信；改为脚本内 redis.call 出错即中止（后续
// 命令不执行）后两条半失败腿都不丢任务。注意 Lua 的原子性同样**不含回滚**：
// 脚本中途出错时已执行的 redis.call 不回滚，脚本须按「失败可重试/幂等」设计。
//
// Redis 版本要求：根包命令面假定 Redis >= 6.2（如 GETDEL）；管道不做
// 老版本回退探测（unknown command 只在 Exec 时暴露，无法在排队期分叉）。
//
// 多键命令与分片客户端（redisx#342）：单机/哨兵/主从下 Del/Exists 的多键
// 是普通多键语义；分片客户端（*redis.ClusterClient/*redis.Ring）下，单条
// 多键命令只能安全服务「同一 slot/分片」的键——建议多键共享非空 hash-tag
// "{tag}"（Cluster 按tag算 slot，Ring 的一致性哈希路由同样先取 tag，一套
// 键写法两端生效）。违反时两类客户端行为不同且都不安全：Cluster 在 Exec
// 时报 CROSSSLOT；Ring 的单条命令按**首键**路由（go-redis cmdShard），只
// 命中单一分片——其余键被**静默**漏删/漏探（无任何错误信号）。为此本类型
// 在**排队期**立约：Del/Exists 多键（len>1）的物理键经实算跨 slot
// （Cluster，redisslot.SameSlot CRC16 实算）或跨分片（Ring，
// GetShardClientForKey 实算）时直接拒绝——返回的 *redis.IntCmd 已携带
// [ErrCrossSlotKeys]（errors.Is 可判定），该命令**不进入管道**（Len 不含、
// Exec/ExecChecked 不执行），排队后立即读 cmd.Err() 即可感知。跨 slot 的
// 删除/探测请分多次单键排队（同一管道仍合并在一次网络往返），或整批走
// cache.RedisCache.DelBatch。单键调用（len(keys)<2）不做校验；同 slot/同
// 分片多键照常单命令排队，语义不变。自封装 UniversalClient 包装器不会被
// 识别为分片形态（与 cache 包同口径：分片部署请直接使用官方客户端类型）。
type Pipeline struct {
	client *Client
	pipe   redis.Pipeliner
}

// Raw 返回底层裸 redis.Pipeliner——不做任何键转换。
// 仅当 Pipeline 未覆盖所需命令时使用；键名（含前缀）由调用方自行负责。
func (p *Pipeline) Raw() redis.Pipeliner {
	return p.pipe
}

// Exec 执行管道中排队的全部命令，返回各命令的结果。
//
// 管道非事务、逐条独立执行、失败不回滚已执行命令（redisx#248，详见类型
// godoc「非事务语义」）——本方法的错误口径不改变该语义。
//
// 错误口径（redisx#214）：返回的 error 是 go-redis 的**首条命令错误**
// （cmdsFirstErr，command.go:263）——多条命令部分失败时只有排在最前的那条
// 进 err，其余错误只在返回的 []redis.Cmder 上逐条可查；首条恰为 redis.Nil
// （Get 未命中）时还会遮蔽其后的真实错误。因此 `err == nil` **不代表整批
// 成功**，必须逐条检查 Cmder.Err()。需要「整批成功」的可直接判出口用
// ExecChecked。
func (p *Pipeline) Exec(ctx context.Context) ([]redis.Cmder, error) {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.Exec(ctx)
}

// ExecChecked 执行管道中排队的全部命令，返回**整批**聚合错误：
// `err == nil` 当且仅当没有任何命令失败，调用方无需再逐条检查 Cmder。
//
// 「整批全绿」是逐条回复的聚合判定，不是原子性承诺——管道非事务、逐条
// 独立执行、失败不回滚已执行命令（redisx#248，详见类型 godoc「非事务语义」）。
//
// 与 Exec 的分工（redisx#214）：Exec 透传 go-redis 的首条错误口径，按
// `err != nil` 判定会静默吞掉后续命令的失败；ExecChecked 聚合每条命令的
// 错误：
//   - 聚合全部非 nil 错误（errors.Join），errors.Is/As 可逐条判定；
//   - redis.Nil 不计入：go-redis 明确「Nil 回复是成功的空值命令」
//     （redis.go:1664），Get/LPop 未命中是合法负回复而非失败——计入会让
//     含读命令的管道恒返回非 nil，出口形同虚设。需要判定「键不存在」请
//     读排队期拿到的 Cmder（Err()/Result() 即 redis.Nil）；
//   - 同一错误铺到多条命令时（传输级失败：连接被拒/超时，go-redis
//     setCmdsErr 全量填充）按等价去重，报错消息不重复 N 遍。
//
// 只返回 error：各命令的结果从排队期方法返回的 Cmder 读取（与 Exec 返回
// 的 []Cmder 是同一批对象）。
func (p *Pipeline) ExecChecked(ctx context.Context) error {
	ctx = contextx.OrBackground(ctx)
	cmds, execErr := p.pipe.Exec(ctx)
	errs := make([]error, 0, len(cmds))
	for _, cmd := range cmds {
		err := cmd.Err()
		if err == nil || errors.Is(err, redis.Nil) {
			continue // 成功；redis.Nil 是合法负回复（见 godoc）
		}
		if containsErr(errs, err) {
			continue // 等价错误已收录（传输级失败全量铺开/同类同值）
		}
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	// 逐条皆成功或仅 redis.Nil：execErr 理论上也只可能是 redis.Nil
	// （go-redis cmdsFirstErr 从 cmds 派生）；非 Nil 时兜底上抛不吞错。
	if execErr != nil && !errors.Is(execErr, redis.Nil) {
		return execErr
	}
	return nil
}

// containsErr 判断 err 是否与 errs 中已收录的某条**等价**（双向 errors.Is，
// 单向会把「包装了已有错误的新错误」误判为重复而丢掉其上下文）。等价场景：
// 传输级失败同一实例铺到每条命令、服务端同类错误同值（proto.Error 为字符串
// 类型）。
func containsErr(errs []error, err error) bool {
	for _, e := range errs {
		if errors.Is(err, e) && errors.Is(e, err) {
			return true
		}
	}
	return false
}

// Discard 丢弃管道中尚未执行的命令。
//
// 签名保持 void 不是吞错误（redisx#169 复核结论）：go-redis v9 的
// Pipeliner.Discard 本身无返回值（pipeline.go:94-96，仅重置 cmds 切片，
// 恒成功）——「已 Exec 的管道 Discard 报 'pipeliner has been executed'」
// 是 v8 的行为，v9 已删除该错误面。本包装没有可透传的 error，无 error
// 可忽略即不违反「error 禁止忽略」硬规则；对已 Exec 管道再 Discard 是
// 安全 no-op（队列本已为空），测试钉住该口径。
func (p *Pipeline) Discard() {
	p.pipe.Discard()
}

// Len 返回管道中排队的命令数量。
func (p *Pipeline) Len() int {
	return p.pipe.Len()
}

// ==================== String 操作 ====================

// Get 获取 key 的值。
func (p *Pipeline) Get(ctx context.Context, key string) *redis.StringCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.Get(ctx, p.client.convertKey(key))
}

// Set 设置 key 的值。
//
// expiration 语义与 Client.Set 直通一致（redisx#216）：0 = 永久键（不下发
// 过期参数），需要过期请传正值；-1 = redis.KeepTTL。
func (p *Pipeline) Set(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.Set(ctx, p.client.convertKey(key), value, expiration)
}

// SetNX 仅当 key 不存在时设置。
func (p *Pipeline) SetNX(ctx context.Context, key string, value any, expiration time.Duration) *redis.BoolCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.SetNX(ctx, p.client.convertKey(key), value, expiration)
}

// GetDel 原子返回 key 的值并删除该键（Redis GETDEL，要求 Redis >= 6.2）。
// 与单发 Client.GetDel 同口径：convertKey 应用 key 前缀，缺失键回 redis.Nil。
func (p *Pipeline) GetDel(ctx context.Context, key string) *redis.StringCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.GetDel(ctx, p.client.convertKey(key))
}

// ==================== Key 操作 ====================

// ErrCrossSlotKeys 表示多键命令在分片客户端（*redis.ClusterClient/*redis.Ring）
// 下被拒绝（redisx#342 起覆盖 Pipeline.Del/Exists；本轮扩展到 Client.Del/
// Exists/Eval*/EvalSha* 与 Pipeline.Eval*/EvalSha*）：实算跨 slot（Cluster，
// redisslot.SameSlot）或跨分片（Ring，GetShardClientForKey）。错误经
// fmt.Errorf %w 包装，errors.Is 判定本哨兵；文案携带操作名、键集与修法（共享
// 非空 hash-tag / 逐键调用 / cache.RedisCache.DelBatch）。Pipeline 路径被拒
// 命令不进入管道（Len 不含、Exec/ExecChecked 不执行），错误在返回的
// *redis.IntCmd/*redis.Cmd 上；Client 路径命令不发出，错误同样在返回 cmd 上。
var ErrCrossSlotKeys = errors.New("redisx: pipeline Del/Exists 多键不在同一 slot/分片（分片客户端已排队期拒绝）")

// rejectedIntCmd / rejectedCmd 把分片校验错误落到返回的 redis 命令上（单源）：
// 命令不发出/不入管道，调用方读 Err()/Result() 即得 ErrCrossSlotKeys 包装。
func rejectedIntCmd(ctx context.Context, err error) *redis.IntCmd {
	cmd := redis.NewIntCmd(ctx)
	cmd.SetErr(err)
	return cmd
}

func rejectedCmd(ctx context.Context, err error) *redis.Cmd {
	cmd := redis.NewCmd(ctx)
	cmd.SetErr(err)
	return cmd
}

// rejectCrossSlotKeys 是 Del/Exists 的排队期立约（redisx#342，详见
// [Pipeline] 类型 godoc「多键命令与分片客户端」）：len<2 恒放行；分片
// 客户端下用**客户端自己的路由语义**逐形态实算——Cluster 按 CRC16 slot
// （redisslot.SameSlot，与 go-redis clusterKeySlot 同一套 hash-tag 规则）、
// Ring 按 ring 一致性哈希（GetShardClientForKey，与 cmdShard 同一路由
// 函数）——跨 slot/分片即返回包装 [ErrCrossSlotKeys] 的错误。单机/哨兵/
// 主从（含自封装包装器）恒放行，既有行为零改动。
func rejectCrossSlotKeys(op string, raw redis.UniversalClient, keys []string) error {
	if len(keys) < 2 {
		return nil
	}
	switch typed := raw.(type) {
	case *redis.ClusterClient:
		if redisslot.SameSlot(keys...) {
			return nil
		}
		return fmt.Errorf("%w: %s 多键 %v 跨 Cluster slot——Exec 将报 CROSSSLOT；请让多键共享非空 hash-tag（如 {app}:u1/{app}:u2）、分多次单键排队（同一管道仍合并一次往返）或改用 cache.RedisCache.DelBatch", ErrCrossSlotKeys, op, keys)
	case *redis.Ring:
		// Ring 不按 CRC16 slot 路由（SameSlot 证明不了同分片）：单条命令
		// 一律发给首键所在分片，跨分片多键被静默截断。用 Ring 自己的
		// 路由函数逐键实算，不等即拒绝。
		first, err := typed.GetShardClientForKey(keys[0])
		if err != nil {
			// %w 双链：ErrCrossSlotKeys 保持排队期拒绝的可判定性，底层
			// （如 Ring 已关停的 pool.ErrClosed）errors.Is 也可穿透——
			// 「客户端关停」与「真跨分片」不该被同一哨兵吞掉语义。
			return fmt.Errorf("%w: %s 多键无法解析 Ring 分片（首键 %q）: %w", ErrCrossSlotKeys, op, keys[0], err)
		}
		for _, k := range keys[1:] {
			other, err := typed.GetShardClientForKey(k)
			if err != nil {
				return fmt.Errorf("%w: %s 多键无法解析 Ring 分片（键 %q）: %w", ErrCrossSlotKeys, op, k, err)
			}
			if other != first {
				return fmt.Errorf("%w: %s 多键 %v 跨 Ring 分片——按首键路由只会命中单一分片、其余键静默缺效；请让多键共享非空 hash-tag（Ring 路由同样先取 tag）、分多次单键排队或改用 cache.RedisCache.DelBatch", ErrCrossSlotKeys, op, keys)
			}
		}
		return nil
	default:
		return nil
	}
}

// Del 删除一个或多个 key。
//
// 多键与分片客户端的立约（redisx#342，详见 [Pipeline] 类型 godoc
// 「多键命令与分片客户端」）：单机/哨兵/主从保持裸 DEL 多键语义不变；
// *redis.ClusterClient 下多键物理键必须同 slot、*redis.Ring 下必须同
// 分片——违反时本方法在**排队期**直接拒绝：返回的 *redis.IntCmd 已携带
// [ErrCrossSlotKeys]（errors.Is 可判定），命令不进入管道（Len 不含、
// Exec/ExecChecked 不执行），不再等 Exec 才报 CROSSSLOT，在 Ring 下更
// 不再静默只删首键分片。跨 slot 删除请分多次单键排队（同一管道仍合并
// 一次往返）或改用 cache.RedisCache.DelBatch；单键调用不做校验。
func (p *Pipeline) Del(ctx context.Context, keys ...string) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	fullKeys, err := p.client.convertKeysForShardedCommand("Del", keys)
	if err != nil {
		return rejectedIntCmd(ctx, err)
	}
	return p.pipe.Del(ctx, fullKeys...)
}

// Exists 检查 key 是否存在。
//
// 多键与分片客户端的立约与 [Pipeline.Del] 完全同口径（redisx#342）：分片
// 客户端下跨 slot（Cluster）/跨分片（Ring）的多键在**排队期**被拒绝——
// 返回的 *redis.IntCmd 已携带 [ErrCrossSlotKeys]，命令不进入管道；否则
// Cluster 等 Exec 报 CROSSSLOT、Ring 按首键路由只探单一分片（其余键
// 静默按不存在计）。单机/哨兵/主从与同 slot 多键语义不变；单键调用
// 不做校验。
func (p *Pipeline) Exists(ctx context.Context, keys ...string) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	fullKeys, err := p.client.convertKeysForShardedCommand("Exists", keys)
	if err != nil {
		return rejectedIntCmd(ctx, err)
	}
	return p.pipe.Exists(ctx, fullKeys...)
}

// Expire 设置 key 的过期时间。
func (p *Pipeline) Expire(ctx context.Context, key string, expiration time.Duration) *redis.BoolCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.Expire(ctx, p.client.convertKey(key), expiration)
}

// ==================== 计数器操作 ====================

// Incr 将 key 的值加 1。
func (p *Pipeline) Incr(ctx context.Context, key string) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.Incr(ctx, p.client.convertKey(key))
}

// IncrBy 将 key 的值增加指定增量。
func (p *Pipeline) IncrBy(ctx context.Context, key string, value int64) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.IncrBy(ctx, p.client.convertKey(key), value)
}

// Decr 将 key 的值减 1。
func (p *Pipeline) Decr(ctx context.Context, key string) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.Decr(ctx, p.client.convertKey(key))
}

// DecrBy 将 key 的值减少指定减量。
func (p *Pipeline) DecrBy(ctx context.Context, key string, value int64) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.DecrBy(ctx, p.client.convertKey(key), value)
}

// ==================== Hash 操作 ====================

// HGet 获取 hash 中指定字段的值。
func (p *Pipeline) HGet(ctx context.Context, key, field string) *redis.StringCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.HGet(ctx, p.client.convertKey(key), field)
}

// HSet 设置 hash 中的一个或多个字段。
func (p *Pipeline) HSet(ctx context.Context, key string, values ...any) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.HSet(ctx, p.client.convertKey(key), values...)
}

// HDel 删除 hash 中的一个或多个字段。
func (p *Pipeline) HDel(ctx context.Context, key string, fields ...string) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.HDel(ctx, p.client.convertKey(key), fields...)
}

// HGetAll 获取 hash 中所有字段和值。
func (p *Pipeline) HGetAll(ctx context.Context, key string) *redis.MapStringStringCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.HGetAll(ctx, p.client.convertKey(key))
}

// ==================== List 操作 ====================

// LPush 将一个或多个值插入列表头部。
func (p *Pipeline) LPush(ctx context.Context, key string, values ...any) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.LPush(ctx, p.client.convertKey(key), values...)
}

// RPush 将一个或多个值插入列表尾部。
func (p *Pipeline) RPush(ctx context.Context, key string, values ...any) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.RPush(ctx, p.client.convertKey(key), values...)
}

// LPop 移除并返回列表头部元素。
func (p *Pipeline) LPop(ctx context.Context, key string) *redis.StringCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.LPop(ctx, p.client.convertKey(key))
}

// RPop 移除并返回列表尾部元素。
func (p *Pipeline) RPop(ctx context.Context, key string) *redis.StringCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.RPop(ctx, p.client.convertKey(key))
}

// LRange 获取列表指定范围的元素。
func (p *Pipeline) LRange(ctx context.Context, key string, start, stop int64) *redis.StringSliceCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.LRange(ctx, p.client.convertKey(key), start, stop)
}

// LLen 获取列表长度。
func (p *Pipeline) LLen(ctx context.Context, key string) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.LLen(ctx, p.client.convertKey(key))
}

// ==================== Set 操作 ====================

// SAdd 向集合添加一个或多个成员。
func (p *Pipeline) SAdd(ctx context.Context, key string, members ...any) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.SAdd(ctx, p.client.convertKey(key), members...)
}

// SMembers 获取集合所有成员。
func (p *Pipeline) SMembers(ctx context.Context, key string) *redis.StringSliceCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.SMembers(ctx, p.client.convertKey(key))
}

// SIsMember 判断成员是否在集合中。
func (p *Pipeline) SIsMember(ctx context.Context, key string, member any) *redis.BoolCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.SIsMember(ctx, p.client.convertKey(key), member)
}

// SRem 从集合移除一个或多个成员。
func (p *Pipeline) SRem(ctx context.Context, key string, members ...any) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.SRem(ctx, p.client.convertKey(key), members...)
}

// ==================== Sorted Set 操作 ====================

// ZAdd 向有序集合添加一个或多个成员。
func (p *Pipeline) ZAdd(ctx context.Context, key string, members ...redis.Z) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.ZAdd(ctx, p.client.convertKey(key), members...)
}

// ZRange 获取有序集合指定范围的成员。
func (p *Pipeline) ZRange(ctx context.Context, key string, start, stop int64) *redis.StringSliceCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.ZRange(ctx, p.client.convertKey(key), start, stop)
}

// ZRangeWithScores 获取有序集合指定范围的成员（含分数）。
func (p *Pipeline) ZRangeWithScores(ctx context.Context, key string, start, stop int64) *redis.ZSliceCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.ZRangeWithScores(ctx, p.client.convertKey(key), start, stop)
}

// ZRem 从有序集合移除一个或多个成员。
func (p *Pipeline) ZRem(ctx context.Context, key string, members ...any) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.ZRem(ctx, p.client.convertKey(key), members...)
}

// ZCard 获取有序集合的成员数。
func (p *Pipeline) ZCard(ctx context.Context, key string) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.ZCard(ctx, p.client.convertKey(key))
}

// ==================== Lua 脚本 ====================

// Eval 执行 Lua 脚本。
//
// 多键脚本的分片立约（#342 同族纪律）：单机/哨兵/主从零变化；
// *redis.ClusterClient 下脚本按首键路由，KEYS 必须同 slot（跨 slot 服务端
// 在 Exec 期报 CROSSSLOT）；*redis.Ring 下脚本同样只落首键分片——**其余
// 分片上的 KEYS 读到的是空值（零错误）**，脚本拿到半真数据静默出错。跨
// slot/分片的键集在**排队期**直接拒绝：返回的 *redis.Cmd 携带
// [ErrCrossSlotKeys]，命令不进入管道（Len 不含、Exec 不执行）。同 slot/同
// 分片（如共享非空 hash-tag {app}:u1/{app}:u2）照常放行。
func (p *Pipeline) Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	ctx = contextx.OrBackground(ctx)
	fullKeys, err := p.client.convertKeysForShardedCommand("Eval", keys)
	if err != nil {
		return rejectedCmd(ctx, err)
	}
	return p.pipe.Eval(ctx, script, fullKeys, args...)
}

// EvalSha 通过 SHA1 执行已缓存的 Lua 脚本。多键键集的分片立约与 [Pipeline.Eval] 相同。
func (p *Pipeline) EvalSha(ctx context.Context, sha1 string, keys []string, args ...any) *redis.Cmd {
	ctx = contextx.OrBackground(ctx)
	fullKeys, err := p.client.convertKeysForShardedCommand("EvalSha", keys)
	if err != nil {
		return rejectedCmd(ctx, err)
	}
	return p.pipe.EvalSha(ctx, sha1, fullKeys, args...)
}

// EvalRO 执行只读 Lua 脚本。多键键集的分片立约与 [Pipeline.Eval] 相同。
func (p *Pipeline) EvalRO(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	ctx = contextx.OrBackground(ctx)
	fullKeys, err := p.client.convertKeysForShardedCommand("EvalRO", keys)
	if err != nil {
		return rejectedCmd(ctx, err)
	}
	return p.pipe.EvalRO(ctx, script, fullKeys, args...)
}

// EvalShaRO 通过 SHA1 执行已缓存的只读 Lua 脚本。多键键集的分片立约与 [Pipeline.Eval] 相同。
func (p *Pipeline) EvalShaRO(ctx context.Context, sha1 string, keys []string, args ...any) *redis.Cmd {
	ctx = contextx.OrBackground(ctx)
	fullKeys, err := p.client.convertKeysForShardedCommand("EvalShaRO", keys)
	if err != nil {
		return rejectedCmd(ctx, err)
	}
	return p.pipe.EvalShaRO(ctx, sha1, fullKeys, args...)
}

// ==================== Pub/Sub ====================

// Publish 向频道发布消息（频道名经 convertKey 套前缀，与单发 Client.Publish 同口径）。
func (p *Pipeline) Publish(ctx context.Context, channel string, message any) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return p.pipe.Publish(ctx, p.client.convertKey(channel), message)
}
