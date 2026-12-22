package distlock

import (
	"context"
	"sync"
	"time"

	"github.com/oekit/concurrency/async"
)

// lockState 管理单个锁/槽位的自动续期状态（per-key 隔离）。
// ownerID 记录本状态对应的持有者——RedisLocker 为锁 ownerID，Semaphore 为
// 本代会话 token（P1-3 起由 identifier 改为随机 token，同 identifier 的旧会话
// 不能误停新会话 watchdog）；停止/校验时比对，防止超时后的陈旧持有者误杀
// 新持有者的续期。
type lockState struct {
	ownerID  string
	stopChan chan struct{}
	cancel   context.CancelFunc
	once     sync.Once
	// drained 在续期 goroutine 退出（所有退出分支）时关闭，drainOnce 保证
	// 重复启动/停止下只关闭一次。这是给测试的**退出确认协议**：drained 关闭
	// 即意味着「该 watchdog 不再发起任何续期命令、且在途续期调用已返回」，
	// 测试可据此断言「停后命令数不再增长」而无需用固定 sleep 猜观察窗口。
	// 生产路径零值不参与任何判定；直接构造 lockState 的单测可留 nil
	// （closeDrained 跳过）。
	drained   chan struct{}
	drainOnce sync.Once

	// mu 守护 releasing/stopped 状态标记（与心跳 goroutine 的退出判定
	// 配对）：releasing 表示本代 Unlock/Release 已发包、正处于正常释放
	// 窗口（失败时恢复）；stopped 表示状态已停止/摘除（终态）。心跳在
	// cleanup/回调前同时确认仍在册、未 stopped、未 releasing，避免正常
	// Unlock/Release 窗口误触发 onLockLost/onSlotLost。
	mu        sync.Mutex
	releasing bool
	stopped   bool
}

// renewWatchdog 是自动续期 watchdog 状态机的**包内单源**（#159）：RedisLocker
// 与 Semaphore 的 startAutoRenew 此前整份复制约 90 行，#33（重复启动孤儿
// goroutine）与 #39（maxLifetime 计时器被 defer 提前 Stop）两个历史 bug 都
// 被迫在两份拷贝里各打一遍补丁。收敛后 interval 推导、maxLifetime 三态、
// lifetimeTimer 生命周期、Swap-停旧收尾、「瞬时错误重试 / 锁槽丢失即退出」
// 的分支语义全部只有一份；两个类型只注入各自的 renew 闭包与告警文案
// （onRetryErr / onLost / onGaveUp），逐分支行为与历史两份拷贝等价。
type renewWatchdog struct {
	// state 是本次续期的运行态（ownerID/stopChan/cancel），已由
	// [newRenewWatchdog] 原子换入所属类型的状态表。
	state *lockState
	// renewCtx 与锁/槽位绑定而非调用方 context：独立 derived context，
	// 调用方 ctx 取消不中断续期。
	renewCtx context.Context
	// interval 续期间隔（[renewIntervalFrom] 推导）；maxLifetime 续期最大
	// 生命周期（pkg/distlock.MaxLifetime 三态，0 = 无 deadline）。
	interval    time.Duration
	maxLifetime time.Duration
	// renew 单次续期：true = 成功；false = 锁/槽已丢失（watchdog 必须退出，
	// 继续执行会与新持有者并发/超出配额）；error = 通信故障（下一 tick 重试，
	// goroutine 退出即锁在 TTL 后静默失效，不能因抖动放弃）。
	renew func(ctx context.Context) (bool, error)
	// onRetryErr 瞬时错误告警；onLost 锁/槽丢失告警；onGaveUp 达最大生命
	// 周期放弃续期告警（安全网触发，参数为生效的 maxLifetime 值）。
	onRetryErr func(err error)
	onLost     func()
	onGaveUp   func(maxLifetime time.Duration)
	// cleanup 在 goroutine 因锁/槽丢失或达 maxLifetime 退出时调用，供所属
	// 类型从状态表 CompareAndDelete 本次 state（#257）。此前清理只发生在
	// Unlock/Release 路径：Redis 故障/逐出后 watchdog 自行退出，sync.Map
	// 条目永久残留——高基数锁键下形成无界泄漏。CompareAndDelete 以指针
	// 身份校验，窗口期新持有者换入的 state 不会被误删；返回是否真的摘除
	// 了本 state（false = 已被 stop/替换/移除 ⇒ 不得再触发丢失回调）。
	// 可为 nil（单测直接构造 watchdog 时）。
	cleanup func() bool
	// ticks 与 lifetime 是测试注入的驱动源（nil 时分别使用真实
	// time.Ticker / time.Timer）：单测可手动发一个 tick 或关闭 lifetime
	// 通道，精确控制「第几次续期」「安全网到点」的时序，不依赖墙钟。
	// 生产路径两者恒为 nil，行为与注入前逐分支一致。
	ticks    <-chan time.Time
	lifetime <-chan time.Time
}

// newRenewWatchdog 创建续期 watchdog 并把新状态原子换入 m。mapKey 是状态表的
// 键（RedisLocker 的锁 key / Semaphore 的 identifier），ownerID 是状态归属
// 身份（RedisLocker 的锁 value / Semaphore 的 identifier）——Locker 的状态表
// 按 key 索引、owner 记在 state 内，两者不可混用。覆盖旧 state 前先停掉它
// （防御性，#33）：同一键的旧 state 若仍在续期，它的 goroutine 只能等下一个
// tick 才发现锁/槽已不属于自己——既泄漏 goroutine，又打出误导性的丢失告警。
// 新获取成功（SetNX 通过/幂等刷新成功）意味着旧持有者的锁已不存在或槽位仍是
// 本人的，停掉旧续期是安全的。
func newRenewWatchdog(m *sync.Map, mapKey, ownerID string) *renewWatchdog {
	renewCtx, cancel := context.WithCancel(context.Background())
	st := &lockState{
		ownerID:  ownerID,
		stopChan: make(chan struct{}),
		cancel:   cancel,
		drained:  make(chan struct{}),
	}
	if old, ok := m.Swap(mapKey, st); ok {
		if prev, ok := old.(*lockState); ok {
			stopState(prev)
		}
	}
	return &renewWatchdog{
		state:    st,
		renewCtx: renewCtx,
		// 身份校验清理（#257）：只删「本 state 仍是 map 当前值」的条目。
		// 若窗口期内新持有者已换入新 state（Acquire 成功/幂等刷新），
		// CompareAndDelete 返回 false 原样保留，不会误杀新续期。
		cleanup: func() bool { return m.CompareAndDelete(mapKey, st) },
	}
}

// startAutoRenew 启动续期 goroutine。方法名刻意保持 startAutoRenew：#33 回归
// 测试按运行时栈帧文本计数续期 goroutine（帧名含该标记），收敛实现不改观测面。
func (w *renewWatchdog) startAutoRenew() {
	state := w.state
	stopChan := state.stopChan
	renewCtx := w.renewCtx

	async.GoSafe(func() {
		// 退出确认协议：无论从哪个分支返回，drained 都在 goroutine 真正
		// 退出时关闭；defer 位于 renew 调用之外 ⇒ 关闭时刻必然晚于在途
		// 续期调用的返回（不会有「命令还在半路」的观察窗）。
		defer closeDrained(state)

		// tick/lifetime 测试注入（nil = 真实 Ticker/Timer）。注入路径同样
		// 在 goroutine 内部获取、defer 释放，生命周期语义与生产路径一致。
		var tickC <-chan time.Time
		if w.ticks != nil {
			tickC = w.ticks
		} else {
			ticker := time.NewTicker(w.interval)
			defer ticker.Stop()
			tickC = ticker.C
		}

		// 计时器必须在 goroutine 内部创建并停止（#39）：defer 是函数级的，
		// 放在创建 watchdog 的函数里会在其返回的瞬间就 Stop 掉计时器 ——
		// 派发完 goroutine 后该函数立刻返回 ⇒ lifetimeC 永不就绪 ⇒
		// `case <-lifetimeC` 是死代码 ⇒ maxLifetime 安全网从未生效。
		var lifetimeTimer *time.Timer
		var lifetimeC <-chan time.Time
		if w.lifetime != nil {
			lifetimeC = w.lifetime
		} else if w.maxLifetime > 0 {
			lifetimeTimer = time.NewTimer(w.maxLifetime)
			defer lifetimeTimer.Stop()
			lifetimeC = lifetimeTimer.C
		}

		for {
			select {
			case <-renewCtx.Done():
				return
			case <-stopChan:
				return
			case <-lifetimeC:
				// 达到最大续期生命周期：放弃续期，锁/槽在 TTL/slotTTL 后自然
				// 过期回收。这是忘记 Unlock/Release 时的安全网（默认 10×ttl）。
				//
				// 退出前先 claimExit：state 已 stopped/被新持有者替换时清理
				// 失败，不得触发 onGaveUp（旧续期误报新持有者的锁丢失）；
				// 正常 Unlock/Release 窗口（releasing 已标记）同样不回调，
				// 仅静默清掉本代状态后退出（安全网语义不变）。
				claimed, releasing := w.claimExit()
				if claimed {
					w.onGaveUp(w.maxLifetime)
					return
				}
				if releasing {
					w.discardStateLocked()
				}
				return
			case <-tickC:
				ok, err := w.renew(renewCtx)
				if err != nil {
					// 瞬时错误（网络抖动、failover）不放弃：下一个 tick 重试。
					// 续期 goroutine 一旦退出，锁/槽将在 TTL 后静默失效。
					w.onRetryErr(err)
					continue
				}
				if !ok {
					// 锁/槽已丢失（易主/过期回收/被接管）或正处于正常释放
					// 窗口：先 claimExit 原子确认本 state 仍在册、未 stopped、
					// 未 releasing。正常 Unlock/Release 已发包（releasing=true）
					// 时续期失败是预期中间态——保持存活等待释放方停止或失败
					// 恢复，绝不误触发 onLost/onLockLost；state 已被 stop/替换
					// 时清理失败，同样静默退出。
					claimed, releasing := w.claimExit()
					if releasing {
						continue
					}
					if !claimed {
						return
					}
					w.onLost()
					return
				}
			}
		}
	})
}

// claimExit 在 watchdog 退出（丢锁/放弃续期）前原子确认本 state 仍是活动
// 持有者：未 stopped、未 releasing、且 CompareAndDelete 仍能摘除本 state
// 指针（未被新持有者替换/已被正常释放摘除）。返回 (claimed, releasing)：
//   - claimed=true：已摘除本 state（cleanup 未注入时视为成功），允许回调；
//   - releasing=true：本代正处于正常 Unlock/Release 窗口，本次不得回调；
//   - 两者 false：state 已 stopped/被替换/不在册，静默退出。
func (w *renewWatchdog) claimExit() (claimed, releasing bool) {
	st := w.state
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.stopped {
		return false, false
	}
	if st.releasing {
		return false, true
	}
	if w.cleanup != nil && !w.cleanup() {
		return false, false
	}
	st.stopped = true
	return true, false
}

// discardStateLocked 在安全网到点且本代处于 releasing 窗口时静默摘除状态
// （不触发回调、不误删替换后的新 state）：正常 Unlock/Release 若成功会自行
// stop（幂等），若通信失败本代 watchdog 已到最大生命周期不再续期。
func (w *renewWatchdog) discardStateLocked() {
	st := w.state
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.stopped {
		return
	}
	if w.cleanup != nil {
		_ = w.cleanup()
	}
	st.stopped = true
}

// cleanupState 调用所属类型的身份校验清理（#257）；返回是否真的摘除了本
// state（未注入 cleanup 的单测构造视为成功）。清理/回调前复核 state 状态
// 由 claimExit 统一承担。
func (w *renewWatchdog) cleanupState() bool { //nolint:unparam // 返回是否摘除成功，测试断言使用
	if w.cleanup == nil {
		return true
	}
	return w.cleanup()
}

// closeDrained 关闭退出确认通道（nil 安全，drainOnce 幂等）：由续期
// goroutine 的 defer 调用，测试经 [lockState.drained] 等待「不再有在途续期
// 命令」的确定性同步点。
func closeDrained(st *lockState) {
	if st.drained != nil {
		st.drainOnce.Do(func() { close(st.drained) })
	}
}

// stopState 停掉一个续期状态（幂等，once 保护）：取消 derived context 并
// 关闭 stopChan，goroutine 的两个退出通道同时就绪。
func stopState(st *lockState) {
	st.once.Do(func() {
		st.mu.Lock()
		st.stopped = true
		st.mu.Unlock()
		if st.cancel != nil {
			st.cancel()
		}
		close(st.stopChan)
	})
}

// markStateReleasing 在 Unlock/Release 发包前标记本代 state 进入正常释放
// 窗口：watchdog 续期失败/安全网到点时先看到 releasing，不触发丢失回调。
// 仅当 state 仍在册且 ownerID 匹配时标记；返回被标记的 state（无状态或已
// stopped 返回 nil）。发送失败时调用 clearStateReleasing 恢复。
func markStateReleasing(m *sync.Map, mapKey, ownerID string) *lockState {
	st := loadOwnedState(m, mapKey, ownerID)
	if st == nil {
		return nil
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.stopped {
		return nil
	}
	st.releasing = true
	return st
}

// clearStateReleasing 在 Unlock/Release 发包失败后恢复 releasing 标记：
// watchdog 继续充当续期兜底（锁/槽可能仍在）。已 stopped 的 state 不复位。
func clearStateReleasing(st *lockState) {
	if st == nil {
		return
	}
	st.mu.Lock()
	if !st.stopped {
		st.releasing = false
	}
	st.mu.Unlock()
}

// loadOwnedState 取出 mapKey 当前状态并校验归属：只有 ownerID 与调用方一致
// 才返回该状态，否则返回 nil（不存在或已易主——调用方不得触碰他人状态）。
//
// 这是状态清理的第一步（P2-9）：修复前的 LoadAndDelete 会**无条件取出**
// 当前值，owner 不匹配时再 LoadOrStore 回填——若窗口期内新会话状态被它自己
// 的 CompareAndDelete 清掉，旧状态就会被永久回填（sync.Map 残留）。先 Load
// 再校验归属彻底移除了「取出再回填」路径。
func loadOwnedState(m *sync.Map, mapKey, ownerID string) *lockState {
	v, ok := m.Load(mapKey)
	if !ok {
		return nil
	}
	st, ok := v.(*lockState)
	if !ok || st.ownerID != ownerID {
		return nil
	}
	return st
}

// deleteAndStopState 是状态清理的第二步：仅当 st 仍是 map 当前值
// （CompareAndDelete 以指针身份命中）才停止它并返回 true。窗口期新状态已
// 换入时返回 false——新续期原样保留，旧状态也不会被回填。
func deleteAndStopState(m *sync.Map, mapKey string, st *lockState) bool {
	st.mu.Lock()
	if st.stopped {
		st.mu.Unlock()
		return false
	}
	if !m.CompareAndDelete(mapKey, st) {
		st.mu.Unlock()
		return false
	}
	st.stopped = true
	st.mu.Unlock()
	stopState(st)
	return true
}

// stopStateIfOwner 是 RedisLocker.stopRenewState 与 Semaphore.stopAutoRenew
// 的单源实现：Load（含 owner 校验）→ CompareAndDelete（身份校验）→ stopState。
// 两步各自与并发换入的状态做比对，任何窗口内被新持有者替换的状态都不会被
// 停掉，旧状态也不会被回填（P2-9）。返回是否真的停掉了本代状态。
func stopStateIfOwner(m *sync.Map, mapKey, ownerID string) bool {
	st := loadOwnedState(m, mapKey, ownerID)
	if st == nil {
		return false
	}
	return deleteAndStopState(m, mapKey, st)
}

// renewIntervalFrom 推导自动续期间隔（#159 单源，Locker 与 Semaphore 同口径）：
// 显式配置（WithRenewInterval / WithSemaphoreRenewInterval）优先；未配置时
// ttl/2——续期失败的容忍窗口 = 剩余半个 TTL。亚毫秒 TTL 收紧到 1ms 下限，
// 避免高频 ticker 空转（续期毫秒量化的下限同为 1ms，见 internal/ttl.Millis/#54）；
// 下限只在**由 ttl 推导**时收紧，显式配置不动。推导结果仍非正时兜底 1s
// （time.NewTicker 对非正间隔会 panic）。
func renewIntervalFrom(configured, ttl time.Duration) time.Duration {
	interval := configured
	if interval <= 0 {
		interval = ttl / 2
		if interval < time.Millisecond {
			interval = time.Millisecond
		}
	}
	if interval <= 0 {
		interval = 1 * time.Second
	}
	return interval
}

// renewMaxLifetime 的三态逻辑（#159：0（未设置）= 10×ttl；负值 = 不限制
// （返回 0 表示无 deadline）；正值 = 显式上限）已随 #534 收敛进
// pkg/distlock.MaxLifetime——单源:pkg/distlock.MaxLifetime。
// 调用点：RedisLocker.startAutoRenew 与 Semaphore.startAutoRenew。
