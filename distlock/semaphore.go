package distlock

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/oekit/logx"
	"github.com/oekit/pkg/besteffort"
	pkgdistlock "github.com/oekit/pkg/distlock"
	"github.com/oekit/pkg/errors"
	"github.com/redis/go-redis/v9"

	"github.com/oekit/pkg/contextx"
)

// 会话纪元（P1-3）：member 仍是 identifier（同一 identifier 幂等刷新/查询的
// 对外语义不变），但每次成功 Acquire 生成随机会话 token，由旁路 hash
// （[semaphoreOwnerKey]）按 identifier 绑定；占槽/续期/释放全部校验 token。
// 弃子到点后仍在后台续跑的 ZREM、迟到的旧会话 watchdog 都只会命中自己那一
// 代 token，不可能误删/误停同 identifier 的新会话。
//
// token 存旁路 hash 而非 score：score 是 slotTTL 过期语义的唯一载体
// （ZSCORE/ZREMRANGEBYSCORE 直接按毫秒时间戳比较），IEEE double 在 1.7e12
// 量级只剩约 11 bit 尾数可编码 token 哈希，碰撞概率 1/2048 不足以做安全
// 判定；旁路 hash 存完整随机 token（128 bit），score 语义零改动。
//
// semaphoreAcquireScript 原子「清过期 → 已持有幂等刷新 → 容量检查 → 占槽」。
// KEYS[1]=key（ZSET）KEYS[2]=owner hash；
// ARGV[1]=identifier ARGV[2]=now_ms ARGV[3]=expiry_ms ARGV[4]=max ARGV[5]=token。
// 已持有（ZSCORE 命中，含已过期但未及清理的陈旧条目——此时槽在容量口径上
// 已让出，刷新即重新占用自己的空位）直接刷新过期时间并换入本会话 token
// 返回 1（同一 identifier 的重复 Acquire 即新会话接管）；
// 否则先按 score 清掉过期槽（同步 HDEL 其 owner 字段，避免 hash 无界残留）
// 再检查容量，成员集合大小任何时刻都不会超过 max，插入路径全部经过容量检查
// 或幂等刷新。
var semaphoreAcquireScript = redis.NewScript(`
local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
if score then
	redis.call('ZADD', KEYS[1], ARGV[3], ARGV[1])
	redis.call('HSET', KEYS[2], ARGV[1], ARGV[5])
	return 1
end
while true do
	local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[2], 'LIMIT', 0, 256)
	if #expired == 0 then
		break
	end
	for i = 1, #expired do
		redis.call('ZREM', KEYS[1], expired[i])
		redis.call('HDEL', KEYS[2], expired[i])
	end
end
if redis.call('ZCARD', KEYS[1]) < tonumber(ARGV[4]) then
	redis.call('ZADD', KEYS[1], ARGV[3], ARGV[1])
	redis.call('HSET', KEYS[2], ARGV[1], ARGV[5])
	return 1
end
return 0
`)

// semaphoreRenewScript 仅「token 匹配且未过期」的槽可续期。
// KEYS[1]=key（ZSET）KEYS[2]=owner hash；
// ARGV[1]=identifier ARGV[2]=now_ms ARGV[3]=expiry_ms ARGV[4]=token。
// token 不匹配（同 identifier 已被新会话接管）或槽已过期（或已被清理）一律
// 返回 0：续期不得借旧会话 token 复活他人的槽，也不得把已让出的配额续回来。
var semaphoreRenewScript = redis.NewScript(`
local owner = redis.call('HGET', KEYS[2], ARGV[1])
if not owner or owner ~= ARGV[4] then
	return 0
end
local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
if score and tonumber(score) > tonumber(ARGV[2]) then
	redis.call('ZADD', KEYS[1], ARGV[3], ARGV[1])
	return 1
end
return 0
`)

// semaphoreReleaseScript 按会话 token 幂等释放。
// KEYS[1]=key（ZSET）KEYS[2]=owner hash；ARGV[1]=identifier ARGV[2]=token。
// 仅当 owner 字段存在且等于本会话 token 才 ZREM（返回删除条数，0 表示槽已
// 不在）；token 不匹配（槽已易主到同 identifier 的新会话）返回 0 且不触碰
// 任何状态——视为已释放，幂等成功。旧会话迟到的 ZREM 因此不可能删掉新会话。
var semaphoreReleaseScript = redis.NewScript(`
local owner = redis.call('HGET', KEYS[2], ARGV[1])
if not owner or owner ~= ARGV[2] then
	return 0
end
local removed = redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('HDEL', KEYS[2], ARGV[1])
return removed
`)

// semaphoreCleanupScript 清理过期槽并同步清掉旁路 owner 字段，返回清理条数。
// KEYS[1]=key（ZSET）KEYS[2]=owner hash；
// ARGV[1]=threshold_ms（score <= threshold 视为过期/超宽限）。
// 分块（每批 256）ZRANGEBYSCORE → ZREM/HDEL：一次拉全量过期成员会在 Lua
// 侧构造无界数组，分块把脚本内存压到常量级。
var semaphoreCleanupScript = redis.NewScript(`
local removed = 0
while true do
	local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 256)
	if #expired == 0 then
		break
	end
	for i = 1, #expired do
		redis.call('ZREM', KEYS[1], expired[i])
		redis.call('HDEL', KEYS[2], expired[i])
		removed = removed + 1
	end
end
return removed
`)

// semaphoreOwnerKey 返回会话 token 旁路 hash 的键名，并保证 Redis Cluster
// 下与主 ZSET 键落在同一 slot（多键 Lua 脚本的硬前提）：
//   - key 含非空 hash tag（首个 '{' 与其后首个 '}'，内容非空）→ 直接追加
//     ":owner"；首个 tag 未变，slot 不变；
//   - 无 tag 且不含 '}' → 包成 "{key}:owner"，tag 内容恰为完整 key，
//     slot = CRC16(key)，与裸 key 的原 slot 相同；
//   - 无 tag 但含 '}'（病态键，如 "a}b"）→ 无法构造同 slot 键，退化为
//     普通后缀：单机/哨兵/主从语义不受影响，Redis Cluster 下多键脚本会
//     CROSSSLOT——此类 key 不支持集群部署（文档已注明）。
func semaphoreOwnerKey(key string) string {
	if i := strings.IndexByte(key, '{'); i >= 0 {
		if j := strings.IndexByte(key[i+1:], '}'); j > 0 {
			return key + ":owner"
		}
	}
	if !strings.ContainsRune(key, '}') {
		return "{" + key + "}:owner"
	}
	return key + ":owner"
}

// semaphoreKeys 返回本信号量 Lua 脚本访问的键：ZSET + token 旁路 hash。
func (s *Semaphore) semaphoreKeys() []string {
	return []string{s.key, semaphoreOwnerKey(s.key)}
}

// releaseTimeout 是 Semaphore.Release 弃子限时（besteffort.Do）的墙钟上界。
//
// 口径对齐 pkg/distlock.ReleaseTimeout（3s，单源在 pkg/distlock/withlock.go
// ReleaseUncancelable）：context.WithoutCancel 只剥离调用方的取消信号
// （连同 deadline），裸 WithoutCancel 的 ZREM 在网络半开/慢盘下只剩底层
// socket ReadTimeout 兜底——真实墙钟上界由弃子限时补回（redisx#296 基准
// 裁决：裸 WithTimeout 对 go-redis 默认配置（CTE=false）是虚构的，打不断
// 在途 socket 读；CTE=true 则恰在到点取消还在途的命令）。到点返回
// besteffort.ErrTimeout（不走 context.DeadlineExceeded），命令后台继续至
// 自然完成。Locker.Unlock 的释放纪律由 pkg ReleaseUncancelable 单源承担
// （WithLock 链路），本变量只参与 Semaphore 释放路径。
// 包内 var 而非 const：测试可注入更短上界。
var releaseTimeout = 3 * time.Second

// semaphoreSession 是本实例最近一次成功 Acquire 建立的会话记录（P1-3）。
// token 是会话令牌，Release/Renew 在发起时从这里**同步**取值——不经网络，
// 因此弃子后台续跑、迟到重试都带着发起时刻那一代 token；expires 是本地槽
// 过期点（now+slotTTL，Renew 成功刷新），供惰性清扫回收纯 TTL 使用（不
// Release 也不续期）的残留条目。
type semaphoreSession struct {
	token   string
	expires time.Time
}

// sessionSweepEvery 每 N 次成功 Acquire 触发一次过期会话清扫（摊薄 O(n)）。
const sessionSweepEvery = 64

// newSemaphoreToken 生成会话令牌：crypto/rand 16 字节 → 32 位十六进制。
// 128 bit 随机空间下两次 Acquire 撞 token 的概率可忽略，token 是判定「同
// identifier 的哪一代会话」的唯一依据。
func newSemaphoreToken() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}

// Semaphore 是基于 Redis ZSET 的分布式信号量：同一时刻最多 max 个持有者，
// 配额跨实例/跨进程共享——distlock.Locker 表达不了的「N 个持有者」场景
// （多实例全局并发上限、配额共享资源槽位）。
//
// 槽模型：member = 调用方提供的 identifier，score = 槽过期时间的 Unix 毫秒
// 时间戳（阈值口径同为毫秒）。持有者崩溃后不再 Renew，槽在 slotTTL 后
// 过期，由任意后续 Acquire/Cleanup 原子回收——不永久占槽，配额自愈。
//
// 会话纪元（P1-3）：每次成功 Acquire 生成随机会话 token，ZSET member/score
// 语义不变（同一 identifier 幂等刷新/查询），token 绑定在旁路 hash
// （[semaphoreOwnerKey]，identifier → token）并由各脚本校验。Release/Renew
// 只对 token 匹配的槽生效：弃子到点后仍在后台续跑的 ZREM、迟到的旧会话
// watchdog 都不可能误删/误停同 identifier 的新会话。
//
// 可选自动续期（[WithSemaphoreAutoRenew]，#126，与 RedisLocker 的
// WithAutoRenew 家族同构）：Acquire 成功后 watchdog 按 slotTTL/2（缺省推导）
// 周期续期保槽，长任务不再需要下游手拼 watchdog；Release 后即停。手动
// Renew 与 watchdog 解耦，两种口径可并存（各自独立调用）。
//
// 时间基准为构造后的服务器本地时钟：多实例间只需近似同步（槽过期判定
// 以 Redis 端 score 对比为准，脚本原子执行，时钟偏差只影响 slotTTL 的
// 实际有效期长度，不破坏容量上界）。
//
// 本类型不提供无 Redis 降级模式：信号量承载的是全局配额语义，降级放行
// 会静默突破上界，nil client 一律报错。
type Semaphore struct {
	client  redis.UniversalClient
	key     string
	max     int
	slotTTL time.Duration
	// now 可注入时钟：测试越过 slotTTL 验证过期回收，不真等。
	now func() time.Time

	// 自动续期配置（#126，仅构造期经选项写入）
	autoRenew     bool
	renewInterval time.Duration
	// maxAutoRenew 自动续期最大生命周期：0 = 默认 10×slotTTL；
	// 负值 = 不限制（兼容旧行为）；正值 = 显式上限。
	maxAutoRenew time.Duration
	// log 是 per-instance 日志（与 RedisLocker 的 WithLogger 同形）：watchdog
	// 告警只进该 logger，缺省为实例私有的 logx.Delegating("distlock")。
	log logx.Logger
	// onSlotLost 是自动续期丢失槽位/放弃续期的回调（#257，选项
	// WithSemaphoreOnLockLost）：watchdog goroutine 内同步触发。
	onSlotLost func(identifier string)
	// sessions 是自动续期运行态：identifier → *lockState，state.ownerID 存
	// 本代会话 token（对位 RedisLocker 的锁 ownerID）。watchdog 的 Swap/
	// CompareAndDelete/停止口径与 Locker 同一份 [renewWatchdog] 单源。
	sessions sync.Map

	// sessionMu/sessionTokens 是全部会话的本地令牌表（P1-3）：identifier →
	// 最近一次成功 Acquire 的 {token, expires}。与 sessions 分开是因为非
	// 自动续期会话只需 token（无 goroutine/状态机），且该表按本地过期点惰性
	// 清扫——不引入无界残留。beginSession 在同一把锁内换入 token 并启动
	// watchdog，保证「表里的 token」与「在转的 watchdog」永远同一代。
	sessionMu     sync.Mutex
	sessionTokens map[string]*semaphoreSession
	// sweepTick 驱动惰性清扫节奏（每 sessionSweepEvery 次成功 Acquire 一次）。
	sweepTick atomic.Uint32
}

// SemaphoreOption 配置 Semaphore 的可选参数。
type SemaphoreOption func(*Semaphore)

// WithSemaphoreAutoRenew 启用自动续期 watchdog（#126，与 RedisLocker 的
// WithAutoRenew 同构）：Acquire 成功后自动续期槽位直到 Release。
// interval 缺省 slotTTL/2（与 Lock 同推导，[WithSemaphoreRenewInterval] 可
// 自定义）；Renew 失败经 [WithSemaphoreLogger] 上报告警；
// [WithSemaphoreMaxAutoRenew] 安全网同 Lock 语义（忘 Release 时续期到期
// 自行退出，槽位 slotTTL 后自然回收）。Renew 返回 (false, nil)（槽位已被
// 回收重分配）时告警并退出 watchdog——「以为自己还占着配额」是静默脑裂
// 形态，调用方应重新 Acquire。
func WithSemaphoreAutoRenew() SemaphoreOption {
	return func(s *Semaphore) { s.autoRenew = true }
}

// WithSemaphoreRenewInterval 设置自动续期间隔，默认 slotTTL/2。
// 仅在启用 [WithSemaphoreAutoRenew] 时生效；d <= 0 忽略（保留默认推导）。
func WithSemaphoreRenewInterval(d time.Duration) SemaphoreOption {
	return func(s *Semaphore) {
		if d > 0 {
			s.renewInterval = d
		}
	}
}

// WithSemaphoreMaxAutoRenew 设置自动续期的最大生命周期（安全网）。
// 忘记 Release 时，续期 goroutine 到期后自行退出并记 Warn，槽位在 slotTTL
// 后自然过期回收——不形成永久占槽 + goroutine 泄漏。
//   - 0（默认）：10×slotTTL；
//   - 负值：不限制（需调用方保证 Release 一定被调用）；
//   - 正值：显式上限。
//
// 仅在启用 [WithSemaphoreAutoRenew] 时生效。
func WithSemaphoreMaxAutoRenew(d time.Duration) SemaphoreOption {
	return func(s *Semaphore) { s.maxAutoRenew = d }
}

// WithSemaphoreLogger 注入 per-instance 日志（与 RedisLocker 的 WithLogger
// 同形，#120）：自动续期 watchdog 的告警（续期失败/槽位丢失/超过最大生命
// 周期）只进该 logger，宿主的 zap/slog/hlog 体系无需动进程级 logx.SetDefault
// 即可收编本组件的日志。传 nil 保留缺省（实例私有的 logx.Delegating("distlock")，
// 落点与历史行为一致）。
func WithSemaphoreLogger(lg logx.Logger) SemaphoreOption {
	return func(s *Semaphore) {
		if lg != nil {
			s.log = lg
		}
	}
}

// WithSemaphoreOnLockLost 设置槽位丢失回调（#257）：仅在启用
// [WithSemaphoreAutoRenew] 时生效。语义与 RedisLocker 的 WithOnLockLost 同形：
//
//   - 续期返回 (false, nil)：槽位已过期回收/被 Release/配额被他人接管；
//   - 达到 [WithSemaphoreMaxAutoRenew] 最大生命周期主动放弃续期——槽位会在
//     slotTTL 后自然回收，调用方同样不得再假设自己占着配额。
//
// identifier 为 Acquire 时提供的持有者身份。回调在 watchdog goroutine 内
// **同步**执行，必须快速返回且不得阻塞。用途：长任务中途丢槽后立即停止
// 工作并重新 Acquire/放弃任务——继续执行会突破全局并发上限。
func WithSemaphoreOnLockLost(fn func(identifier string)) SemaphoreOption {
	return func(s *Semaphore) { s.onSlotLost = fn }
}

// NewSemaphore 创建分布式信号量。key 为完整 Redis key（ZSET），
// max 为最大并发持有者数，slotTTL 为单次占槽的有效期。
// max/slotTTL 非法时在使用时报错（与 distlock 其余入口的 fail-fast 口径一致）。
func NewSemaphore(client redis.UniversalClient, key string, max int, slotTTL time.Duration, opts ...SemaphoreOption) *Semaphore {
	s := &Semaphore{
		client:  client,
		key:     key,
		max:     max,
		slotTTL: slotTTL,
		now:     time.Now,
		log:     logx.Delegating("distlock"),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// logr 返回本实例的 logger；零值实例（未经构造器）兜底回包级缺省，绝不 nil。
func (s *Semaphore) logr() logx.Logger {
	if s.log != nil {
		return s.log
	}
	return log
}

// validate 构造参数与运行条件的统一 fail-fast 校验。
func (s *Semaphore) validate() error {
	if s.client == nil {
		return errors.New("distlock: semaphore requires a non-nil redis client (no graceful degradation for quota semantics)")
	}
	if s.max <= 0 {
		return errors.Newf("distlock: semaphore max must be positive, got %d", s.max)
	}
	if s.slotTTL <= 0 {
		return errors.Newf("distlock: semaphore slotTTL must be positive, got %v", s.slotTTL)
	}
	return nil
}

// Acquire 尝试占一个槽（非阻塞）。
// identifier 为持有者身份（如「实例 ID:任务 ID」），同一 identifier 重复
// Acquire 是幂等刷新（不占两个槽）。
//
// 每次成功 Acquire 建立**新会话**：生成随机会话 token 绑定到旁路 owner hash，
// 并登记到本实例的会话表。旧会话的 watchdog 被安全停掉；旧会话此后任何迟到
// 的 Release/Renew 都因 token 不匹配而无法触碰新会话的槽（P1-3）。由此
// Release 幂等语义按会话 token，不再可能误删同 identifier 新会话。
// 返回 false 表示槽满。内部原子清理过期槽：崩溃持有者的槽在此自愈回收，
// 无需外部 watchdog。启用 [WithSemaphoreAutoRenew] 时，占槽成功即启动自动
// 续期 watchdog（同一 identifier 重复 Acquire 会重启 watchdog，旧 goroutine
// 被安全停掉）。
func (s *Semaphore) Acquire(ctx context.Context, identifier string) (bool, error) {
	ctx = contextx.OrBackground(ctx)
	if identifier == "" {
		return false, errors.New("distlock: semaphore identifier must not be empty")
	}
	if err := s.validate(); err != nil {
		return false, err
	}
	token, err := newSemaphoreToken()
	if err != nil {
		return false, errors.Wrapf(err, "redis semaphore acquire failed: generate session token")
	}
	now := s.now()
	ok, err := semaphoreAcquireScript.Run(ctx, s.client, s.semaphoreKeys(),
		identifier, now.UnixMilli(), now.Add(s.slotTTL).UnixMilli(), s.max, token).Int()
	if err != nil {
		return false, errors.Wrapf(err, "redis semaphore acquire failed")
	}
	if ok == 1 {
		s.beginSession(identifier, token, now)
	}
	return ok == 1, nil
}

// Renew 续期：仅当本实例持有 identifier 且槽未过期时，把过期时间顺延
// slotTTL。脚本在「score > now」之外叠加会话 token 校验（P1-3）：槽已被同
// identifier 的新会话接管时旧会话不能续期，无法把别人的配额续回来。
// 返回 false 表示槽已丢失（过期回收/已被 Release/已被新会话接管/本实例无
// 该 identifier 的会话）——调用方 watchdog 收到 false 应停止工作并重新
// Acquire，继续执行会超出配额；error 表示 Redis 通信故障，可重试。
//
// 注意：Renew 只续本实例 Acquire 建立的会话（token 在发起时从本地会话表
// 同步取得），不支持跨实例代续期。
func (s *Semaphore) Renew(ctx context.Context, identifier string) (bool, error) {
	ctx = contextx.OrBackground(ctx)
	if identifier == "" {
		return false, errors.New("distlock: semaphore identifier must not be empty")
	}
	if err := s.validate(); err != nil {
		return false, err
	}
	token, ok := s.loadSessionToken(identifier)
	if !ok {
		return false, nil
	}
	return s.renewSlot(ctx, identifier, token)
}

// renewSlot 是带会话 token 的续期实现：公开 Renew 与 watchdog 共用。watchdog
// 通过闭包捕获 Acquire 时的 token，绝不重新查表——否则旧会话可能在同
// identifier 新会话接管后「替别人续期」，形成静默脑裂（P1-3 交错二）。
func (s *Semaphore) renewSlot(ctx context.Context, identifier, token string) (bool, error) {
	now := s.now()
	ok, err := semaphoreRenewScript.Run(ctx, s.client, s.semaphoreKeys(),
		identifier, now.UnixMilli(), now.Add(s.slotTTL).UnixMilli(), token).Int()
	if err != nil {
		return false, errors.Wrapf(err, "redis semaphore renew failed")
	}
	if ok == 1 {
		s.touchSession(identifier, token, now.Add(s.slotTTL))
	}
	return ok == 1, nil
}

// Release 释放本实例为 identifier 建立的会话所持有的槽，幂等：未持有
// （已过期回收/重复释放/本实例无该会话）也返回 nil（槽位语义天然幂等，与
// Locker.Unlock 的显式 ErrLockNotHeld 契约有意不同，#115）。
//
// Release 幂等语义按会话 token，不再可能误删同 identifier 新会话（P1-3）：
// token 在 Release 发起时从本地会话表**同步**取得，随后脚本只对 owner hash
// 仍等于该 token 的槽执行 ZREM——弃子到点后仍在后台续跑的 ZREM（ZREM 已在
// 网络半开下挂了很久）、旧会话的迟到重试，都只会命中自己那一代 token，同
// identifier 已被新会话接管的槽原样保留。无本实例会话（从未 Acquire/已释放/
// 新构造的实例）时返回 nil 且不触碰 Redis——凭 identifier 跨实例代释放不再
// 支持（token 无从校验，放行即重新引入误删新会话的竞态）。
//
// 与自动续期 watchdog 的时序（#126，对齐 Locker.Unlock 的 #115 口径）：
// 释放（网络）先行、watchdog 后停——释放结果明确（nil，含幂等未持有）才停；
// 通信故障与弃子到点同口径（结果未决：槽位可能仍在），watchdog 继续续期
// 兜底，调用方可重试 Release。停 watchdog 同样按 token 比对（state.ownerID
// == 本次 Release 的会话 token），迟到的旧会话 Release 不会停掉新会话的
// watchdog（P1-3 交错二）。
//
// ctx 解耦（#257，与 Unlock 同口径对齐 pkg/distlock.ReleaseUncancelable）：
// 调用方 ctx 已取消时仍必须把 ZREM 发出去，否则槽位孤儿到 slotTTL 过期。
// 上界（redisx#296）：弃子限时 besteffort.Do 承担真实墙钟上界——到点向
// 调用方返回 besteffort.ErrTimeout，ZREM 后台继续至自然完成（socket
// ReadTimeout 兜底）；本层不再叠裸 WithTimeout（CTE=false 下虚构、CTE=true
// 下恰在到点取消在途 ZREM），CTE 配置两态下语义一致。
func (s *Semaphore) Release(ctx context.Context, identifier string) error {
	ctx = contextx.OrBackground(ctx)
	if identifier == "" {
		return errors.New("distlock: semaphore identifier must not be empty")
	}
	if err := s.validate(); err != nil {
		return err
	}
	// token 在发起时同步取定（P1-3）：此后即便同 identifier 被新会话接管，
	// 本次释放携带的仍是本代 token，脚本侧不匹配即不删。
	token, ok := s.loadSessionToken(identifier)
	if !ok {
		return nil
	}
	// WithoutCancel 先剥调用方取消（#257，取消不吞释放动作——取消/到期的
	// ctx 会让 go-redis 在发包前返回 context.Canceled），besteffort.Do 再给
	// 真实墙钟上界：到点返回 TimeoutError 时 ZREM 已在后台继续，之后没有
	// 任何 deadline 会打断它。
	err := besteffort.Do(context.WithoutCancel(ctx), releaseTimeout, "distlock.semaphore-release", func(uctx context.Context) error {
		_, err := semaphoreReleaseScript.Run(uctx, s.client, s.semaphoreKeys(), identifier, token).Result()
		return err
	})
	if err != nil {
		return errors.Wrapf(err, "redis semaphore release failed")
	}
	// 结果明确（含脚本 token 不匹配返回 0）：本代会话到此结束，清本地 token
	// 并停本代 watchdog（token 比对，新会话状态原样保留）。
	s.endSession(identifier, token)
	s.stopAutoRenew(identifier, token)
	return nil
}

// Cleanup 清理「已过期超过 olderThan」的槽，返回清理条数。
// olderThan=0 清理所有已过期槽；olderThan>0 留出宽限，只清过期时间
// 早于 now-olderThan 的（巡检时避免干扰刚到期的边界槽）。
//
// olderThan 必须 >= 0（#257 fail-fast，与 SetWithTTL/ttl<=0 的零值笔误
// 护栏同口径）：负值时 threshold = now+|olderThan| 落在未来，
// ZREMRANGEBYSCORE -inf <未来> 会删除**全部**槽位（含活跃持有者）——
// 无告警清空配额、后续 Acquire 突破 max。负宽限没有合法语义，响亮拒绝。
//
// 日常路径无需显式调用——Acquire 内部已原子清理；本方法面向运维巡检
// 与配额占用指标观测。
func (s *Semaphore) Cleanup(ctx context.Context, olderThan time.Duration) (int64, error) {
	ctx = contextx.OrBackground(ctx)
	if err := s.validate(); err != nil {
		return 0, err
	}
	if olderThan < 0 {
		return 0, errors.Newf("distlock: semaphore Cleanup olderThan must be non-negative, got %v (negative threshold would delete live slots)", olderThan)
	}
	threshold := s.now().Add(-olderThan).UnixMilli()
	n, err := semaphoreCleanupScript.Run(ctx, s.client, s.semaphoreKeys(), threshold).Int64()
	if err != nil {
		return 0, errors.Wrapf(err, "redis semaphore cleanup failed")
	}
	return n, nil
}

// startAutoRenew 启动槽位自动续期 watchdog（#126）：每次 Acquire 成功创建
// 独立 lockState（mapKey = identifier，ownerID = 本代会话 token），
// per-identifier 隔离；独立 derived context，续期生命周期与槽位绑定而非
// 调用方 context。ownerID 存 token 而非 identifier（P1-3）：stopAutoRenew
// 与 RedisLocker.stopRenewState 同形按 ownerID 比对，迟到的旧会话不会停掉
// 新会话的续期。
//
// 状态机本体（Swap-停旧、interval 推导、maxLifetime 三态、goroutine 循环）
// 与 RedisLocker 单源同一份 [renewWatchdog]（#159）——#33/#39 两个历史修复
// 从此只有一份；本方法只注入 renew 闭包与告警文案。幂等刷新成功意味着槽位
// 仍是本人的，覆盖旧 state 前先停掉旧续期（newRenewWatchdog 内置的 #33 防御）。
//
// 续期受最大生命周期约束（WithSemaphoreMaxAutoRenew，默认 10×slotTTL）：到期
// 后 goroutine 退出并记 Warn，槽位在 slotTTL 后自然过期回收——防止忘记
// Release 导致永久占槽与 goroutine 泄漏（配额自愈语义重新生效）。退出路径
// 同时清掉本地会话 token（onLost/onGaveUp），后续 Release 不会拿死会话的
// token 去碰 Redis。
func (s *Semaphore) startAutoRenew(identifier, token string) {
	w := newRenewWatchdog(&s.sessions, identifier, token)
	w.interval = renewIntervalFrom(s.renewInterval, s.slotTTL)
	// 三态口径单源:pkg/distlock.MaxLifetime(0→10×ttl、负→0 不限、正→显式)。
	w.maxLifetime = pkgdistlock.MaxLifetime(s.maxAutoRenew, s.slotTTL)
	w.renew = func(ctx context.Context) (bool, error) {
		return s.renewSlot(ctx, identifier, token)
	}
	w.onRetryErr = func(err error) {
		s.logr().Warn("auto renew failed, will retry",
			"key", s.key, "identifier", identifier, logx.ErrKey, err)
	}
	w.onLost = func() {
		// Renew 返回 (false, nil)：槽位已丢失（过期回收/已被 Release/配额被
		// 他人接管）——「以为自己还占着配额」是静默脑裂形态（#126），调用方
		// 应重新 Acquire。
		s.endSession(identifier, token)
		s.logr().Warn("auto renew failed: semaphore slot lost or recycled",
			"key", s.key, "identifier", identifier)
		if s.onSlotLost != nil {
			s.onSlotLost(identifier)
		}
	}
	w.onGaveUp = func(maxLifetime time.Duration) {
		s.endSession(identifier, token)
		s.logr().Warn("auto renew exceeded max lifetime, giving up slot",
			"key", s.key, "identifier", identifier, "max_lifetime", maxLifetime)
		if s.onSlotLost != nil {
			s.onSlotLost(identifier)
		}
	}
	w.startAutoRenew()
}

// stopAutoRenew 停掉 identifier 对应的续期 watchdog，但仅当状态仍是**本代会话**
// （state.ownerID == token）时。LoadAndDelete 后比对、不匹配原样回填
// （LoadOrStore 保证不覆盖窗口期换入的第三个状态），与 RedisLocker 的
// stopRenewState 同一形态（P1-3 交错二）：A 的 Release 在 ZREM 完成后迟到
// 执行到这里时，同 identifier 的新会话 B 已换入自己的 watchdog——token 不
// 匹配则 B 的状态原样保留，B 不会「以为占着配额但 watchdog 已被停掉」而在
// slotTTL 后静默过期。
func (s *Semaphore) stopAutoRenew(identifier, token string) {
	if v, ok := s.sessions.LoadAndDelete(identifier); ok {
		cur := v.(*lockState)
		if cur.ownerID == token {
			stopState(cur)
		} else {
			s.sessions.LoadOrStore(identifier, cur)
		}
	}
}

// beginSession 登记本代会话 token 并按需启动 watchdog：同一把锁内完成
// 「表项换入 + watchdog 换入」，保证本地 token 表与在转的 watchdog 永远同代
// （避免并发 Acquire 交错出「表里是 B 的 token、在转的是 A 的 watchdog」）。
// 纯 TTL 使用（不 Release）的会话由 sweepSessionsLocked 按本地过期点回收。
func (s *Semaphore) beginSession(identifier, token string, now time.Time) {
	s.sessionMu.Lock()
	defer s.sessionMu.Unlock()
	if s.sessionTokens == nil {
		s.sessionTokens = make(map[string]*semaphoreSession)
	}
	s.sessionTokens[identifier] = &semaphoreSession{token: token, expires: now.Add(s.slotTTL)}
	if s.autoRenew {
		s.startAutoRenew(identifier, token)
	}
	if s.sweepTick.Add(1)%sessionSweepEvery == 0 {
		s.sweepSessionsLocked(now)
	}
}

// loadSessionToken 同步取本实例该 identifier 的会话 token（不经网络）。
func (s *Semaphore) loadSessionToken(identifier string) (string, bool) {
	s.sessionMu.Lock()
	defer s.sessionMu.Unlock()
	ent, ok := s.sessionTokens[identifier]
	if !ok {
		return "", false
	}
	return ent.token, true
}

// endSession 结束 identifier 的本代会话：仅当表中 token 仍是本代才删——窗口
// 期新会话已换入自己的 token 时原样保留（对齐 RedisLocker 的状态回填纪律）。
func (s *Semaphore) endSession(identifier, token string) {
	s.sessionMu.Lock()
	defer s.sessionMu.Unlock()
	if ent, ok := s.sessionTokens[identifier]; ok && ent.token == token {
		delete(s.sessionTokens, identifier)
	}
}

// touchSession 在续期成功后刷新本地过期点：防止清扫把仍在续期的会话 token
// 误删（清扫只看本地时限，Redis 侧 score 才是配额判定的权威）。
func (s *Semaphore) touchSession(identifier, token string, expires time.Time) {
	s.sessionMu.Lock()
	defer s.sessionMu.Unlock()
	if ent, ok := s.sessionTokens[identifier]; ok && ent.token == token {
		ent.expires = expires
	}
}

// sweepSessionsLocked 回收本地过期会话（调用方须持有 sessionMu）：纯 TTL
// 使用且从未 Release 的会话在本地过期后不再需要 token，不清会随唯一
// identifier 无界累积。仍有 watchdog 在转的会话不按本地时限清——续期可能
// 正在失败重试，token 必须留到 watchdog 自己退出（onLost/onGaveUp 会清）。
func (s *Semaphore) sweepSessionsLocked(now time.Time) {
	for id, ent := range s.sessionTokens {
		if !ent.expires.Before(now) {
			continue
		}
		if _, running := s.sessions.Load(id); running {
			continue
		}
		delete(s.sessionTokens, id)
	}
}
