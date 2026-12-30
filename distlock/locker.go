package distlock

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"time"

	"github.com/oekit/logx"
	pkgdistlock "github.com/oekit/pkg/distlock"
	pkgerrors "github.com/oekit/pkg/errors"
	stringx "github.com/oekit/pkg/stringx"
	"github.com/redis/go-redis/v9"

	"github.com/oekit/pkg/contextx"

	"github.com/oekit/redisx/internal/ttl"
)

// log 是包级缺省 logger（懒解析全局 Default）。#120 后 RedisLocker 与
// Semaphore 的实例日志走 per-instance 的 l.log / s.log（缺省同样是
// Delegating("distlock")，行为不变）；本变量是零值实例（未经构造器）时
// logr() 的兜底。WithLock 释放失败的告警已随契约单源上提 pkg（etcdx#123，
// 走 log/slog），不再经本变量。
var log = logx.Delegating("distlock")

// 哨兵错误集（etcdx#123 契约单源后改为**别名**指向 [pkgdistlock] 的同一套
// 值——同进程只此一套哨兵，下游用本包或 pkg 侧任一写法 errors.Is 都命中，
// 两仓各自 errors.New 造成的「同文案不同值、跨包判定恒 false」从此不可能；
// 文案以本仓历史为基准，逐字不变）。变量仍保存在本包名下：既有调用方的
// `distlock.ErrLockTimeout` 等引用零改动。
var (
	// ErrLockNotAcquired 表示锁被其他实例持有，获取失败。
	ErrLockNotAcquired = pkgdistlock.ErrLockNotAcquired

	// ErrLockTimeout 表示在指定超时时间内未能获取锁。
	ErrLockTimeout = pkgdistlock.ErrLockTimeout

	// ErrLockNotHeld 表示解锁时锁不存在或已易主——本次 Unlock **没有删除任何锁**
	// （#115）。典型成因：锁 TTL 过期后已被他人重新获取、或对同一 (key, ownerID)
	// 重复 Unlock。与 [Renew] 返回 (false, nil) 的「锁已丢失」语义对齐：调用方
	// 收到本哨兵即说明自己已不再持有锁，**不得继续在临界区内工作**（继续执行会
	// 与新持有者并发）；errors.Is 判定，与其它 Redis 错误（可重试的通信故障）
	// 区分。
	ErrLockNotHeld = pkgdistlock.ErrLockNotHeld
)

var unlockScript = redis.NewScript(`
	if redis.call("get", KEYS[1]) == ARGV[1] then
		return redis.call("del", KEYS[1])
	else
		return 0
	end
`)

// renewScript Lua 续期脚本（原子 check-and-renew）。
// 用 PEXPIRE 毫秒精度：SETEX秒级精度对 sub-second TTL 会截断为 0，
// EXPIRE 0 在 Redis 里等价于立即删除。
//
// **脚本自身也兜住「删锁」**（2026-10-28，#54）：即便调用方传入 ≤ 0 的
// 毫秒值，脚本也只返回 0（续期失败），**绝不执行 PEXPIRE 0** ⇒
// 「锁被删掉却报告续期成功」这种事不可能再发生。
var renewScript = redis.NewScript(`
	if redis.call('get', KEYS[1]) == ARGV[1] then
		local ms = tonumber(ARGV[2])
		if not ms or ms <= 0 then
			return 0
		end
		return redis.call('pexpire', KEYS[1], ARGV[2])
	else
		return 0
	end
`)

// RedisLocker 是基于 Redis 的分布式锁实现。
type RedisLocker struct {
	client              redis.UniversalClient
	prefix              string
	gracefulDegradation bool
	retryInterval       time.Duration
	// retryJitter 是 Lock 重试等待的抖动比例（v0.19.0，[WithRetryJitter]）：
	// 0 = 不抖动（默认，行为与 v0.18 一致）；(0,1) = interval×(1±ratio)
	// 均匀随机（见 [RedisLocker.retryDelay]）。
	retryJitter float64
	// jitter 是 [0,1) 均匀随机源，缺省 math/rand.Float64；测试可注入确定值
	// （仅在 retryJitter>0 时被调用）。
	jitter   func() float64
	onLock   func(key string, acquired bool, err error)
	onUnlock func(key string, err error)
	// onLockLost 是自动续期丢失锁/放弃续期的回调（#257，WithOnLockLost）：
	// 在 watchdog goroutine 内同步触发，应用可据此取消长临界区工作或把
	// 健康检查转 red——丢锁后继续执行会与新持有者并发（静默脑裂）。
	onLockLost func(key string)
	// log 是 per-instance 日志（#120）：构造期经 WithLogger 注入，缺省为
	// 本实例私有的 logx.Delegating("distlock")（与既有包级缺省行为一致——
	// 仍是懒解析全局 Default，宿主未 SetDefault 时落 stderr；区别是组件名
	// 随实例携带，且注入后告警只进该实例的 logger，不再与进程全局耦合）。
	log logx.Logger

	// 自动续期相关
	autoRenew     bool
	renewInterval time.Duration
	// maxAutoRenew 自动续期最大生命周期：0 = 默认 10×ttl；
	// 负值 = 不限制（兼容旧行为）；正值 = 显式上限。
	maxAutoRenew time.Duration

	// per-key 锁状态（key → *lockState）
	locks sync.Map
}

// RedisLockerOption 配置 RedisLocker 的可选参数。
type RedisLockerOption func(*RedisLocker)

// WithPrefix 设置锁 key 前缀，默认为 "lock"；有效键 = prefix=="" ? key :
// prefix+":"+key。例如 WithPrefix("fuxi") 生成 key "fuxi:<user-key>"；
// WithPrefix("") 表示无前缀（产出 "<user-key>"），与 Semaphore 的
// [WithSemaphorePrefix] 空前缀语义一致。
func WithPrefix(prefix string) RedisLockerOption {
	return func(l *RedisLocker) { l.prefix = prefix }
}

// WithGracefulDegradation 启用无 Redis 时的降级模式。
// 当 Redis 不可用（client 为 nil）时，加锁操作直接成功（适合单实例部署）。
func WithGracefulDegradation() RedisLockerOption {
	return func(l *RedisLocker) { l.gracefulDegradation = true }
}

// WithRetryInterval 设置 Lock() 重试间隔，默认 100ms。
//
// **非正值被忽略**（保留默认 100ms）：time.NewTicker 对非正间隔会直接
// panic（"non-positive interval for NewTicker"），而这里是选项函数、
// 没有返回值可报错 ⇒ 传 0/负值不该把进程带崩。
func WithRetryInterval(d time.Duration) RedisLockerOption {
	return func(l *RedisLocker) {
		if d <= 0 {
			return
		}
		l.retryInterval = d
	}
}

// WithRetryJitter 给 Lock 的重试等待加均匀随机抖动（v0.19.0）。
//
// 基准 interval 取 [WithRetryInterval]（默认 100ms）；启用后每次实际等待为
//
//	interval × (1 + ratio × (2u - 1)),  u ∈ [0,1) 均匀随机
//
// 即落在 interval×(1-ratio) 到 interval×(1+ratio) 之间（±ratio）。用途是
// 打散同批实例的重试节奏：固定间隔会让同时启动的多个实例始终同相重试，
// 形成周期性尖峰；抖动后各自的等待错开，锁释放后的争抢更平滑。
//
// ratio 合法范围 [0,1)：
//   - 0（默认/未设置）：不抖动，等待恒为 interval，行为与 v0.18 完全一致；
//   - (0,1)：抖动幅度，越接近 1 等待区间越宽（下限仍恒为正）。
//
// 超范围（ratio<0、ratio>=1、NaN/±Inf）在**构造期 panic**：选项族是
// func(*RedisLocker) 无 error 返回值，静默忽略会让「以为抖动已生效」的
// 配置无声漂移；这与 [WithRetryInterval] 对非正值的「忽略保留默认」口径
// 不同——非正 interval 有过得去的安全缺省可回落，非法 ratio 没有能保持
// 调用方意图的缺省，属于编程错误，按本仓构造期 fail-fast 惯例直接 panic。
//
// 抖动只改变重试节奏，**不改变 timeout 的严格上界语义**（#178）：到点后
// 不再投递新的抢锁尝试；启用抖动时单次等待还会按剩余 timeout 截断，不会
// 因抖动放大而睡过 deadline（ratio=0 保持 v0.18 的固定间隔形态，见
// [RedisLocker.Lock]）。
func WithRetryJitter(ratio float64) RedisLockerOption {
	if math.IsNaN(ratio) || ratio < 0 || ratio >= 1 {
		panic(fmt.Sprintf("distlock: WithRetryJitter ratio must be in [0,1), got %v", ratio))
	}
	return func(l *RedisLocker) { l.retryJitter = ratio }
}

// WithLogger 注入 per-instance 日志（#120，与 oagentkit sqllease 的
// WithLeaderLogger 同形）：自动续期 watchdog 的告警（续期失败/锁丢失/超过
// 最大生命周期）只进该 logger，宿主的 zap/slog/hlog 体系无需动进程级
// logx.SetDefault 即可收编本组件的日志。传 nil 保留缺省（实例私有的
// logx.Delegating("distlock")，落点与历史行为一致）；typed-nil 同判保留缺省
// （#442，isNilLogger），不把 nil 指针实现装成实例 logger。
func WithLogger(log logx.Logger) RedisLockerOption {
	return func(l *RedisLocker) {
		if !isNilLogger(log) {
			l.log = log
		}
	}
}

// WithOnLock 设置加锁事件回调。
// acquired=true 表示成功，acquired=false 表示锁被占用，err 非 nil 表示 Redis 错误。
// 用于日志记录和监控。
func WithOnLock(fn func(key string, acquired bool, err error)) RedisLockerOption {
	return func(l *RedisLocker) { l.onLock = fn }
}

// WithOnUnlock 设置解锁事件回调。
// err 语义与 Unlock 返回值一致（#115）：nil = 锁已删除；ErrLockNotHeld =
// 锁不存在或已易主（陈旧持有者，未删任何锁）；其它 = Redis 通信故障。
// 用于日志记录和监控。
func WithOnUnlock(fn func(key string, err error)) RedisLockerOption {
	return func(l *RedisLocker) { l.onUnlock = fn }
}

// WithOnLockLost 设置锁丢失回调（#257）：仅在启用 WithAutoRenew 时生效。
//
// 触发时机（两者均意味着「本实例已不能保证持有锁」）：
//   - 续期返回 (false, nil)：锁已过期易主/被删除（onLost）；
//   - 达到 WithMaxAutoRenew 最大生命周期主动放弃续期（onGaveUp）——锁会在
//     TTL 后自然过期，调用方同样不得再假设自己持有锁。
//
// key 为业务锁 key（不含 WithPrefix 前缀）。回调在 watchdog goroutine 内
// **同步**执行，必须快速返回且不得阻塞——长耗时逻辑请自行转投递
// （如 send 到 buffered channel）；回调 panic 由 async.GoSafe recover，
// 但不应依赖该兜底。用途：长临界区中途丢锁的静默脑裂防护（取消工作、
// 健康检查转 red、记录审计事件）。
//
// 回调不区分两种触发原因；需要区分时可结合 WithMaxAutoRenew 的配置时长
// 与自身计时判断。
func WithOnLockLost(fn func(key string)) RedisLockerOption {
	return func(l *RedisLocker) { l.onLockLost = fn }
}

// WithAutoRenew 启用自动续期。
// 续期间隔默认为 TTL/2，可通过 WithRenewInterval 自定义。
// Lock 与 TryLock 成功后均启动续期（对称语义）：TryLock 场景的
// 「非阻塞获取 + 持有期续期」不再需要用 Lock(timeout=0) 模拟。
func WithAutoRenew() RedisLockerOption {
	return func(l *RedisLocker) { l.autoRenew = true }
}

// WithRenewInterval 设置自动续期间隔。
// 仅在启用 WithAutoRenew 时生效。
func WithRenewInterval(d time.Duration) RedisLockerOption {
	return func(l *RedisLocker) { l.renewInterval = d }
}

// WithMaxAutoRenew 设置自动续期的最大生命周期（安全网）。
// 忘记 Unlock 时，续期 goroutine 到期后自行退出，锁在 TTL 后自然过期，
// 不会形成永久持锁 + goroutine 泄漏。
//   - 0（默认）：10×ttl；
//   - 负值：不限制（兼容旧行为，需调用方保证 Unlock 一定被调用）；
//   - 正值：显式上限。
//
// 仅在启用 WithAutoRenew 时生效。
func WithMaxAutoRenew(d time.Duration) RedisLockerOption {
	return func(l *RedisLocker) { l.maxAutoRenew = d }
}

// defaultRetryInterval 是 Lock() 的默认重试间隔。
const defaultRetryInterval = 100 * time.Millisecond

// NewRedisLocker 创建基于 Redis 的分布式锁实例。
// client 为 nil 且启用了 WithGracefulDegradation 时，所有操作直接成功。
func NewRedisLocker(client redis.UniversalClient, opts ...RedisLockerOption) *RedisLocker {
	l := &RedisLocker{
		client:        client,
		prefix:        "lock",
		retryInterval: defaultRetryInterval,
		jitter:        rand.Float64,
		log:           logx.Delegating("distlock"),
	}
	for _, opt := range opts {
		opt(l)
	}
	return l
}

// logr 返回本实例的 logger（#120，watchdog 告警取用）；零值实例（未经
// 构造器）或 nil / typed-nil 实例 logger（#442）兜底回包级缺省，绝不 nil。
func (l *RedisLocker) logr() logx.Logger {
	if !isNilLogger(l.log) {
		return l.log
	}
	return log
}

func (l *RedisLocker) lockKey(key string) string {
	if l.prefix == "" {
		return key
	}
	return l.prefix + ":" + key
}

// TryLock 尝试获取分布式锁（非阻塞，单次尝试）。
// 返回 (ownerID, nil) 表示成功，ownerID 用于后续 Unlock。
// 返回 ("", ErrLockNotAcquired) 表示锁被占用。
// 返回 ("", err) 表示 Redis 错误。
// 启用 WithAutoRenew 时，成功获取后与 Lock 对称地启动自动续期。
func (l *RedisLocker) TryLock(ctx context.Context, key string, ttl time.Duration) (string, error) {
	ctx = contextx.OrBackground(ctx)
	if l.client == nil && l.gracefulDegradation {
		// graceful 模式下同样注册 lockState 保持 Lock/Unlock 状态机对称。
		if l.autoRenew {
			l.startAutoRenew(ctx, key, "no-redis", ttl)
		}
		return "no-redis", nil
	}
	// go-redis SetNX 的 ttl=0 表示永不过期——零值 Duration（未初始化的
	// 常见笔误）会产生打不破的锁，持锁进程崩溃后所有实例永久阻塞。
	if ttl <= 0 {
		return "", pkgerrors.Newf("distlock: ttl must be positive, got %v", ttl)
	}
	// 非法组合 fail-fast：nil client 且未开优雅降级时，缺构造校验会把
	// 故障推迟到第一次加锁的运行时 nil interface panic。
	if l.client == nil {
		return "", pkgerrors.New("distlock: redis client is nil (construct with a client or enable WithGracefulDegradation)")
	}

	// 锁 value 单源:pkg/stringx.RandomToken(16B → base64.StdEncoding,含
	// padding)——与旧 generateValue 编码值域逐字节一致(对拍已验);随机源
	// 失败 error 原样上抛,不静默退化。
	value, err := stringx.RandomToken(16, stringx.TokenBase64Std)
	if err != nil {
		return "", err
	}
	acquired, err := l.client.SetNX(ctx, l.lockKey(key), value, ttl).Result()
	if err != nil {
		if l.onLock != nil {
			l.onLock(key, false, err)
		}
		return "", pkgerrors.Wrapf(err, "redis SetNX failed")
	}
	if !acquired {
		if l.onLock != nil {
			l.onLock(key, false, nil)
		}
		return "", ErrLockNotAcquired
	}
	if l.onLock != nil {
		l.onLock(key, true, nil)
	}
	if l.autoRenew {
		l.startAutoRenew(ctx, key, value, ttl)
	}
	return value, nil
}

// Unlock 释放分布式锁（Lua 原子操作，只有锁的持有者才能释放）。
// ownerID 是 TryLock/Lock 返回的值。
//
// 返回值语义（#115，显式化）：
//   - nil：锁已被本人成功删除；
//   - [ErrLockNotHeld]：锁不存在或已易主，本次 Unlock 没有删除任何锁——
//     TTL 过期易主后陈旧持有者的解锁不再「假成功」（脚本返回 0 被丢弃、
//     err==nil 的旧口径与 Renew 的「锁已丢失」显式契约自相矛盾，也让调用方
//     在不知情下继续假装持有）；errors.Is 判定。
//     **重试 Unlock 返回 ErrLockNotHeld 可能表示上一次已成功释放**（上一次
//     结果未决时的重试是常见模式：锁已被本人删除，本次自然无锁可删，属
//     幂等成功语义，而非新的故障）；
//   - 其它 error：Redis 通信故障（可重试，与 Renew 的 error 语义对齐）。
//
// 续期 watchdog 的时序（#115 第二半）：删锁（网络）先行、watchdog 后停——
// 修复前先 LoadAndDelete 杀 watchdog 再走网络删锁，删锁网络瞬断时
// 「续期已停而锁还挂着」⇒ 锁将在 TTL 后静默失效，调用方却拿到可重试 error
// 误以为还在持有。现在仅当删锁结果明确（成功或非本人）才清理状态；
// 通信故障时 watchdog 继续续期，锁不静默丢失。
//
// 状态清理按「Load → ownerID 校验 → CompareAndDelete」消除竞态（P2-9）：
// ownerID 不匹配时原样保留当前状态，绝不误杀新持有者的续期；CompareAndDelete
// 只删仍是同一状态对象的条目，窗口期换入的第三个状态不会被覆盖，也没有
// LoadAndDelete+回填 造成的旧状态残留。
func (l *RedisLocker) Unlock(ctx context.Context, key string, ownerID string) error {
	ctx = contextx.OrBackground(ctx)
	// graceful 降级模式没有真锁可删：只做状态机对称清理（watchdog 注册了
	// 但无 goroutine），与旧行为一致。
	if l.client == nil && l.gracefulDegradation {
		l.stopRenewState(key, ownerID)
		return nil
	}
	// 非法组合 fail-fast：nil client 且未开优雅降级时，缺这一检查会让
	// unlockScript.Run 在 nil interface 上调用 ⇒ 运行时 nil 指针 panic
	// （TryLock/Renew 都有对称检查，Unlock 此前漏了）。
	if l.client == nil {
		return pkgerrors.New("distlock: redis client is nil (construct with a client or enable WithGracefulDegradation)")
	}

	// 删锁先行（#115）：拿到脚本结果前不碰 watchdog 状态。
	//
	// ctx 解耦（#257，口径对齐 pkg/distlock.ReleaseUncancelable）：调用方
	// ctx 已取消/已过期时仍必须把 DEL 发出去——`defer cancel();
	// defer lock.Unlock(ctx)` 的常见写法下，直接透传会让 go-redis 在发包前
	// 返回 context.Canceled、脚本不执行，锁孤儿到 TTL 过期（ttl=30s 时
	// watchdog 还会继续续期到 10×ttl）。WithoutCancel 剥掉取消信号，保留
	// ctx 取值；WithLock 链路下外层传入的已是 WithoutCancel 形态，本层
	// 再剥一次幂等，直接调用 Unlock 的 caller 同样受保护。
	//
	// 上界（redisx#296）：在外层释放纪律 pkg/distlock.ReleaseUncancelable
	// 的 besteffort 弃子——到点向调用方返回 besteffort.ErrTimeout，DEL 在
	// 后台继续至自然完成（socket ReadTimeout 兜底）。本层不再叠限时：裸
	// WithTimeout 的 deadline 对 go-redis 默认配置（CTE=false）是虚构的
	// （打不断在途 socket 读），CTE=true 则恰在弃子到点把「后台继续」的
	// DEL 取消、孤儿锁窗口回归——本层无 deadline 后 CTE 配置两态下语义
	// 一致。需要墙钟上界的直接调用方请走 ReleaseUncancelable（WithLock 即是）。
	// 发包前标记本代 state 进入正常释放窗口：删锁（网络）期间 watchdog
	// 的续期会返回「锁已不在」，若不标记会误触发 onLockLost。通信失败
	// 时恢复标记（watchdog 继续续期兜底）。
	releasingState := markStateReleasing(&l.locks, key, ownerID)
	uctx := context.WithoutCancel(ctx)
	result, err := unlockScript.Run(uctx, l.client, []string{l.lockKey(key)}, ownerID).Int()
	if err != nil {
		clearStateReleasing(releasingState)
		// 通信故障：锁可能仍在，watchdog 不停（继续续期兜底），状态原样保留。
		werr := pkgerrors.Wrapf(err, "redis unlock failed")
		if l.onUnlock != nil {
			l.onUnlock(key, werr)
		}
		return werr
	}
	// 脚本返回 0：锁不存在或非本人（TTL 过期易主/重复解锁）——显式哨兵，
	// 不再「假成功」。
	if result == 0 {
		l.stopRenewState(key, ownerID)
		if l.onUnlock != nil {
			l.onUnlock(key, ErrLockNotHeld)
		}
		return ErrLockNotHeld
	}

	// 删锁成功，停掉本人的续期状态。
	l.stopRenewState(key, ownerID)
	if l.onUnlock != nil {
		l.onUnlock(key, nil)
	}
	return nil
}

// stopRenewState 清理 key 对应的续期状态：只停/只删属于 ownerID 的状态；
// 属于他人（锁易主后新持有者）的状态原样保留，绝不误杀。
//
// 实现（P2-9）：Load 后先校验 state.ownerID，再 CompareAndDelete（只有仍是
// 同一状态对象才删）并 stopState——单源 [stopStateIfOwner]。此前
// LoadAndDelete→不匹配→LoadOrStore 回填的窗口里，若新状态被它自己的
// CompareAndDelete 清掉，旧状态会被永久回填（sync.Map 残留）；现在没有
// 「无条件取出」也没有回填路径。
func (l *RedisLocker) stopRenewState(key string, ownerID string) {
	stopStateIfOwner(&l.locks, key, ownerID)
}

// Renew 手动续期：原子 check-and-renew（Lua CAS，GET==ownerID → PEXPIRE），
// 只有 ownerID 仍持有锁才续期，毫秒精度。
// 返回 true 表示续期成功；false 表示锁已丢失/易主/过期（调用方应停止
// 当前工作并重新获取锁，继续执行会与新的持有者并发）；error 表示 Redis
// 通信故障（网络抖动等，可重试）。
// 与 WithAutoRenew 的 watchdog 解耦：调用方自管续期节奏，不受
// WithMaxAutoRenew 安全网约束。方法在具体类型 *RedisLocker 上、
// 不进 Locker 接口（etcdx 等其他后端实现保持接口同形可互换）。
func (l *RedisLocker) Renew(ctx context.Context, key, ownerID string, ttlDur time.Duration) (bool, error) {
	ctx = contextx.OrBackground(ctx)
	if l.client == nil && l.gracefulDegradation {
		return true, nil
	}
	if l.client == nil {
		return false, pkgerrors.New("distlock: redis client is nil (construct with a client or enable WithGracefulDegradation)")
	}
	if ttlDur <= 0 {
		return false, pkgerrors.Newf("distlock: ttl must be positive, got %v", ttlDur)
	}
	result, err := renewScript.Run(ctx, l.client, []string{l.lockKey(key)}, ownerID, ttl.Millis(ttlDur)).Int()
	if err != nil {
		return false, pkgerrors.Wrapf(err, "redis renew failed")
	}
	return result == 1, nil
}

// retryDelay 返回 Lock 本次重试的基准等待（含 [WithRetryJitter] 抖动）。
//
//   - retryInterval 非正时兜底为 defaultRetryInterval（结构体字段可被同包
//     代码直接改写，不能把 time.NewTimer 的非法间隔带进 Lock 循环）；
//   - retryJitter=0：直接返回 interval，**不调用随机源**——默认路径与
//     v0.18 的固定间隔等价，注入 jitter 也无法影响（避免下游误以为默认
//     已有抖动）；
//   - retryJitter∈(0,1)：interval×(1+ratio×(2u-1))，u 由 l.jitter 提供
//     （缺省 math/rand.Float64）。
//
// 注入源返回 NaN/越界值或极端 interval 乘法溢出导致非正结果时兜底回
// interval：宁可退化为固定间隔，也不把负/零等待交给 Lock 造成忙等。
func (l *RedisLocker) retryDelay() time.Duration {
	interval := l.retryInterval
	if interval <= 0 {
		interval = defaultRetryInterval
	}
	if l.retryJitter <= 0 {
		return interval
	}
	// 注入 jitter 源时不再白付一次全局 rand.Float64()（2026-12-10 第五波）：
	// 两个随机源语义不同（全局源不可复现、注入源可复现），注入路径的
	// 全局调用纯属浪费且会消耗全局池熵。
	var u float64
	if l.jitter != nil {
		u = l.jitter()
	} else {
		u = rand.Float64()
	}
	d := time.Duration(float64(interval) * (1 + l.retryJitter*(2*u-1)))
	if d <= 0 {
		return interval
	}
	return d
}

// retryWait 把 [RedisLocker.retryDelay] 的等待按 timeout **剩余时间**截断：
// 抖动会把等待放大到 interval×(1+ratio)，剩余 timeout 更短时按剩余睡，
// 避免「睡过 deadline 才醒来封口」把 Lock 的返回时间再往后拖。剩余非正
// 时返回 0（调用方应在等待前完成 deadline 封口检查）。
func (l *RedisLocker) retryWait(remaining time.Duration) time.Duration {
	d := l.retryDelay()
	if remaining <= 0 {
		return 0
	}
	if d > remaining {
		return remaining
	}
	return d
}

// Lock 带超时重试地获取分布式锁（阻塞直到成功或超时）。
// 重试间隔由 WithRetryInterval 配置（默认 100ms）；[WithRetryJitter] 可给
// 该间隔加 ±ratio 的均匀随机抖动（默认关闭，ratio=0 时等待恒为 interval）。
// timeout 是**严格上界**（redisx#178，与 etcdx 侧 context.WithTimeout 的
// 封顶语义对齐）：到点后不再投递新的抢锁尝试，锁即便在超时后才变为可获取
// 也返回 ErrLockTimeout——「超时后返回成功」不存在。timeout=0 仍保留一次
// 非阻塞尝试（两后端对齐面，同 etcdx）。
//
// 抖动只打散同批实例的重试节奏，不改变上述 timeout 语义：启用抖动时单次
// 等待按剩余 timeout 截断（见 [RedisLocker.retryWait]），不会因放大抖动而
// 越过 deadline；ratio=0 保持 v0.18 的固定间隔形态（睡满一个 interval 后
// 醒来封口返回 ErrLockTimeout，#178 的回归时间形态不变）。
//
// 如果启用了自动续期，成功获取锁后会启动续期 goroutine
// （由 TryLock 统一负责，避免同一把锁重复启动续期，#33）。
// 返回 (ownerID, nil) 表示成功。
// 返回 ("", ErrLockTimeout) 表示超时未获取到。
func (l *RedisLocker) Lock(ctx context.Context, key string, ttl time.Duration, timeout time.Duration) (string, error) {
	ctx = contextx.OrBackground(ctx)
	if l.client == nil && l.gracefulDegradation {
		// graceful 模式下也尊重 WithAutoRenew：注册 lockState 让 Unlock
		// 能找到并停止续期（虽然没真续期，状态机对称）。
		if l.autoRenew {
			l.startAutoRenew(ctx, key, "no-redis", ttl)
		}
		return "no-redis", nil
	}

	deadline := time.Now().Add(timeout)

	for {
		ownerID, err := l.TryLock(ctx, key, ttl)
		if err == nil {
			// TryLock 成功时已按「成功即续期」的语义启动自动续期（见 TryLock），
			// 此处不得重复启动：重复启动会用新 state 覆盖旧 state，使先启动的
			// 续期 goroutine 成为孤儿 —— Unlock 的 LoadAndDelete 只停得到后启动
			// 的那个，孤儿要到下一个 tick 才发现锁已不属于自己，并打出误导性的
			// "auto renew failed: lock lost or not owned"（#33）。
			return ownerID, nil
		}
		if !errors.Is(err, ErrLockNotAcquired) {
			return "", err
		}

		if time.Now().After(deadline) {
			return "", ErrLockTimeout
		}

		// 等待统一经 retryDelay 取基准（ratio=0 恰为 interval；>0 时
		// interval×(1±ratio) 均匀随机）。抖动放大等待时按剩余 timeout 截断；
		// ratio=0 不做截断，保留 v0.18 固定间隔的历史时间形态（#178 用例钉住
		// 「睡满一个 interval 后醒来封口」）。两条路径每轮只取一次随机值。
		var wait time.Duration
		if l.retryJitter > 0 {
			wait = l.retryWait(time.Until(deadline))
		} else {
			wait = l.retryDelay()
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return "", ctx.Err()
		case <-timer.C:
		}

		// redisx#178：睡醒后若已越过 deadline，下一轮抢锁投递前封口——
		// 不再投递新的尝试，直接超时返回。deadline 只在失败之后检查时，
		// 锁在超时后才释放的形态（如 timeout=50ms、重试间隔 300ms、他方
		// 120ms 释放）会在 302ms 抢到并返回成功，timeout 不是上界；与
		// etcdx 的 context.WithTimeout 严格封顶语义对齐后，同一接口两后端
		// 「超时后还能不能成功」的答案一致：不能。
		if time.Now().After(deadline) {
			return "", ErrLockTimeout
		}
	}
}

// startAutoRenew 启动自动续期 goroutine。
// 每次 Lock 成功时创建独立的 lockState，per-key 隔离。
// 使用独立的 derived context，续期生命周期与锁绑定而非调用方 context。
//
// 状态机本体（Swap-停旧、interval 推导、maxLifetime 三态、goroutine 循环）
// 单源在包内 [renewWatchdog]（#159）：#33/#39 两个历史修复从此只有一份，
// 本方法只注入 Redis 侧 renew 闭包与告警文案。
//
// 续期受最大生命周期约束（WithMaxAutoRenew，默认 10×ttl）：到期后
// goroutine 退出并记 Warn，锁在 TTL 后自然过期 —— 防止忘记 Unlock
// 导致永久持锁与 goroutine 泄漏（TTL 安全网重新生效）。
func (l *RedisLocker) startAutoRenew(_ context.Context, key string, ownerID string, ttlDur time.Duration) {
	w := newRenewWatchdog(&l.locks, key, ownerID)

	// graceful 降级模式没有真锁，也无从续期；只注册状态保持
	// Lock/Unlock 状态机对称，不启动 goroutine（否则每 tick nil client panic）。
	if l.client == nil {
		return
	}

	w.interval = renewIntervalFrom(l.renewInterval, ttlDur)
	// 三态口径单源:pkg/distlock.MaxLifetime(0→10×ttl、负→0 不限、正→显式)。
	w.maxLifetime = pkgdistlock.MaxLifetime(l.maxAutoRenew, ttlDur)
	w.renew = func(ctx context.Context) (bool, error) {
		result, err := renewScript.Run(ctx, l.client, []string{l.lockKey(key)}, ownerID, ttl.Millis(ttlDur)).Int()
		if err != nil {
			return false, err
		}
		return result == 1, nil
	}
	w.onRetryErr = func(err error) {
		l.logr().Warn("auto renew failed, will retry", "key", key, logx.ErrKey, err)
	}
	w.onLost = func() {
		l.logr().Warn("auto renew failed: lock lost or not owned", "key", key)
		if l.onLockLost != nil {
			l.onLockLost(key)
		}
	}
	w.onGaveUp = func(maxLifetime time.Duration) {
		l.logr().Warn("auto renew exceeded max lifetime, giving up lock", "key", key, "max_lifetime", maxLifetime)
		if l.onLockLost != nil {
			l.onLockLost(key)
		}
	}
	w.startAutoRenew()
}
