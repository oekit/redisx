package distlock

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	pkgdistlock "github.com/oekit/pkg/distlock"
)

// --- #159：watchdog 状态机单源后的共享行为钉 ---
//
// RedisLocker / Semaphore 两条端到端路径的 watchdog 行为（#33 重复启动、
// #39 maxLifetime 计时器、亚毫秒下限、陈旧持有者回填）由既有回归用例钉住
// （locker_autorenew_test.go / locker_autorenew_dup_test.go /
// semaphore_autorenew_test.go / locker_renew_subms_test.go）；本文件补齐
// 收敛后共享单元自身的分支语义测试——分支级等价的直接证据。

// waitForCond 条件等待：cond 为真即返回，超时 t.Fatalf。
func waitForCond(t *testing.T, timeout time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal(msg)
}

// waitCommandCountAbove 等待 miniredis 处理命令数超过 base：用于确认
// 「至少一次续期 tick 已到达 Redis」——只等进度，不睡固定观察时长。
func waitCommandCountAbove(t *testing.T, mr *miniredis.Miniredis, base int) {
	t.Helper()
	waitForCond(t, 3*time.Second, "expected at least one renew command to reach Redis", func() bool {
		return mr.CommandCount() > base
	})
}

// waitSlotScore 等待 ZSET 成员的 score 变为 want（watchdog 已把槽位过期点
// 推进到 want）：确定性进度同步点，替代「睡若干个续期周期再看」。
func waitSlotScore(t *testing.T, mr *miniredis.Miniredis, key, member string, want int64) {
	t.Helper()
	waitForCond(t, 3*time.Second, "semaphore slot score must be refreshed by the watchdog", func() bool {
		score, err := mr.ZScore(key, member)
		return err == nil && int64(score) == want
	})
}

// sendTick 向注入的 tick 通道发一个 tick：watchdog 取走后返回（同步屏障），
// 超时即说明 goroutine 已退出或不再 select 该通道。
func sendTick(t *testing.T, ticks chan time.Time) {
	t.Helper()
	select {
	case ticks <- time.Now():
	case <-time.After(3 * time.Second):
		t.Fatal("watchdog did not consume the injected tick within 3s")
	}
}

// watchdogState 取出状态表中 key 对应的 *lockState（缺失/类型不符即失败）。
func watchdogState(t *testing.T, m *sync.Map, key string) *lockState {
	t.Helper()
	v, ok := m.Load(key)
	if !ok {
		t.Fatalf("watchdog state for %q is not registered", key)
	}
	st, ok := v.(*lockState)
	if !ok {
		t.Fatalf("watchdog state for %q has unexpected type %T", key, v)
	}
	return st
}

// waitDrained 等待续期 goroutine 退出（drained 在 goroutine 的所有退出分支
// 关闭）：关闭后该 watchdog 不可能再发起续期命令，命令计数断言不再需要
// 「稳定观察窗」。
func waitDrained(t *testing.T, st *lockState) {
	t.Helper()
	if st == nil {
		t.Fatal("waitDrained called with nil lockState")
	}
	if st.drained == nil {
		t.Fatal("lockState has no drained channel（construct via newRenewWatchdog or set drained）")
	}
	select {
	case <-st.drained:
	case <-time.After(3 * time.Second):
		t.Fatal("renew watchdog goroutine did not exit within 3s (drained not closed)")
	}
}

// fakeClock 是可原子推进的注入时钟（注入 Semaphore.now / Lockout.now）：
// 测试推进「逻辑时间」验证窗口滑动/槽位过期，不真等；watchdog 的 ticker
// 仍按墙钟触发，两者解耦。
type fakeClock struct{ ns atomic.Int64 }

func newFakeClock(t time.Time) *fakeClock {
	c := &fakeClock{}
	c.ns.Store(t.UnixNano())
	return c
}

func (c *fakeClock) Now() time.Time { return time.Unix(0, c.ns.Load()) }

func (c *fakeClock) Advance(d time.Duration) { c.ns.Add(int64(d)) }

func TestRenewIntervalFrom(t *testing.T) {
	cases := []struct {
		name       string
		configured time.Duration
		ttl        time.Duration
		want       time.Duration
	}{
		{"explicit config wins", 3 * time.Second, time.Minute, 3 * time.Second},
		{"derived ttl/2", 0, time.Minute, 30 * time.Second},
		{"sub-ms ttl clamps to 1ms", 0, 500 * time.Microsecond, time.Millisecond},
		{"tiny ttl clamps to 1ms", 0, time.Millisecond, time.Millisecond},
		{"negative configured falls to derivation", -time.Second, 10 * time.Second, 5 * time.Second},
		{"zero ttl clamps to 1ms", 0, 0, time.Millisecond},
		{"negative ttl clamps to 1ms", 0, -time.Second, time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := renewIntervalFrom(tc.configured, tc.ttl); got != tc.want {
				t.Fatalf("renewIntervalFrom(%v, %v) = %v, want %v", tc.configured, tc.ttl, got, tc.want)
			}
		})
	}
}

// TestRenewMaxLifetime 三态语义已单源进 pkg/distlock.MaxLifetime（本仓本地
// 实现删除）；用例保留为消费侧契约钉——pkg 实现若与 redisx 历史口径漂移
// （0→10×ttl、负→0 表不限、正→显式），本测试即红。
func TestRenewMaxLifetime(t *testing.T) {
	cases := []struct {
		name       string
		configured time.Duration
		ttl        time.Duration
		want       time.Duration
	}{
		{"unset defaults to 10x ttl", 0, time.Minute, 10 * time.Minute},
		{"negative means unlimited (no deadline)", -time.Second, time.Minute, 0},
		{"positive is explicit cap", 5 * time.Second, time.Minute, 5 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := pkgdistlock.MaxLifetime(tc.configured, tc.ttl); got != tc.want {
				t.Fatalf("MaxLifetime(%v, %v) = %v, want %v", tc.configured, tc.ttl, got, tc.want)
			}
		})
	}
}

// TestRenewWatchdog_RetryOnError 瞬时错误不放弃：renew 报错时经 onRetryErr
// 告警并在下一 tick 重试，goroutine 存活（第三个 tick 仍发起续期）。
// 通过注入 tick 通道逐拍驱动：每拍等待 renew 被调用后再发下一拍，
// 不需要真实 5ms ticker 与 sleep。
func TestRenewWatchdog_RetryOnError(t *testing.T) {
	var calls, retryErrs atomic.Int64
	ticks := make(chan time.Time)
	renewed := make(chan struct{}, 3)
	w := &renewWatchdog{
		state:    &lockState{ownerID: "o", stopChan: make(chan struct{}), drained: make(chan struct{})},
		renewCtx: context.Background(),
		interval: time.Hour, // 由 ticks 注入驱动，interval 不生效
		ticks:    ticks,
		renew: func(context.Context) (bool, error) {
			n := calls.Add(1)
			renewed <- struct{}{}
			if n <= 2 {
				return false, errors.New("redis timeout")
			}
			return true, nil
		},
		onRetryErr: func(error) { retryErrs.Add(1) },
		onLost:     func() { t.Error("onLost must not fire on transient errors") },
		onGaveUp: func(time.Duration) {
			t.Error("onGaveUp must not fire without maxLifetime")
		},
	}
	w.startAutoRenew()
	defer func() {
		stopState(w.state)
		waitDrained(t, w.state)
	}()

	for i := 0; i < 3; i++ {
		sendTick(t, ticks)
		select {
		case <-renewed:
		case <-time.After(3 * time.Second):
			t.Fatal("renew was not invoked for an injected tick")
		}
	}
	if got := retryErrs.Load(); got != 2 {
		t.Fatalf("onRetryErr fired %d times, want 2", got)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("renew called %d times, want 3 (retry after transient errors)", got)
	}
}

// TestRenewWatchdog_LostExits 锁/槽丢失即退出：renew 返回 false 时告警一次并
// 退出 goroutine。drained 关闭 = goroutine 已退出且在途 renew 已返回，
// 此后 calls 不再增长（无需 sleep 观察窗）。
func TestRenewWatchdog_LostExits(t *testing.T) {
	var calls, lost atomic.Int64
	ticks := make(chan time.Time)
	renewed := make(chan struct{}, 1)
	w := &renewWatchdog{
		state:    &lockState{ownerID: "o", stopChan: make(chan struct{}), drained: make(chan struct{})},
		renewCtx: context.Background(),
		interval: time.Hour,
		ticks:    ticks,
		renew: func(context.Context) (bool, error) {
			calls.Add(1)
			renewed <- struct{}{}
			return false, nil
		},
		onRetryErr: func(error) { t.Error("onRetryErr must not fire on (false, nil)") },
		onLost:     func() { lost.Add(1) },
		onGaveUp:   func(time.Duration) { t.Error("onGaveUp must not fire without maxLifetime") },
	}
	w.startAutoRenew()

	sendTick(t, ticks)
	select {
	case <-renewed:
	case <-time.After(3 * time.Second):
		t.Fatal("renew was not invoked for the injected tick")
	}
	waitDrained(t, w.state)
	if got := lost.Load(); got != 1 {
		t.Fatalf("onLost fired %d times, want 1", got)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("watchdog kept renewing after loss: calls = %d, want 1", got)
	}
}

// TestRenewWatchdog_MaxLifetimeGivesUp 安全网：maxLifetime 到点（注入的
// lifetime 通道关闭）后 onGaveUp 触发一次，续期停止——drained 关闭即证明
// goroutine 已退出，calls 不可能再增长。
func TestRenewWatchdog_MaxLifetimeGivesUp(t *testing.T) {
	var calls, gaveUps atomic.Int64
	ticks := make(chan time.Time)
	lifetime := make(chan time.Time)
	renewed := make(chan struct{}, 1)
	w := &renewWatchdog{
		state:       &lockState{ownerID: "o", stopChan: make(chan struct{}), drained: make(chan struct{})},
		renewCtx:    context.Background(),
		interval:    time.Hour,
		ticks:       ticks,
		lifetime:    lifetime,
		maxLifetime: 80 * time.Millisecond,
		renew: func(context.Context) (bool, error) {
			calls.Add(1)
			renewed <- struct{}{}
			return true, nil
		},
		onRetryErr: func(error) { t.Error("onRetryErr must not fire") },
		onLost:     func() { t.Error("onLost must not fire while renewal succeeds") },
		onGaveUp:   func(time.Duration) { gaveUps.Add(1) },
	}
	w.startAutoRenew()

	sendTick(t, ticks)
	select {
	case <-renewed:
	case <-time.After(3 * time.Second):
		t.Fatal("renew was not invoked for the injected tick")
	}
	close(lifetime)
	waitDrained(t, w.state)
	if got := gaveUps.Load(); got != 1 {
		t.Fatalf("onGaveUp fired %d times, want 1", got)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("watchdog kept renewing after max lifetime: calls = %d, want 1", got)
	}
}

// TestRenewWatchdog_StopState Stops stopChan/cancel 双通道停止：stopState 后
// goroutine 退出（drained 关闭），不再续期。
func TestRenewWatchdog_StopState(t *testing.T) {
	var calls atomic.Int64
	ticks := make(chan time.Time)
	renewed := make(chan struct{}, 1)
	w := &renewWatchdog{
		state:    &lockState{ownerID: "o", stopChan: make(chan struct{}), drained: make(chan struct{})},
		renewCtx: context.Background(),
		interval: time.Hour,
		ticks:    ticks,
		renew: func(context.Context) (bool, error) {
			calls.Add(1)
			renewed <- struct{}{}
			return true, nil
		},
		onRetryErr: func(error) {},
		onLost:     func() {},
		onGaveUp:   func(time.Duration) {},
	}
	w.startAutoRenew()

	sendTick(t, ticks)
	select {
	case <-renewed:
	case <-time.After(3 * time.Second):
		t.Fatal("renew was not invoked for the injected tick")
	}
	stopState(w.state)
	waitDrained(t, w.state)
	if got := calls.Load(); got != 1 {
		t.Fatalf("watchdog kept renewing after stop: calls = %d, want 1", got)
	}
}

// TestNewRenewWatchdog_SwapStopsPreviousState 换入新 state 前先停掉同身份的
// 旧 state（#33 防御，单源后由 newRenewWatchdog 统一负责）：旧 stopChan 必须
// 被关闭。
func TestNewRenewWatchdog_SwapStopsPreviousState(t *testing.T) {
	var m sync.Map
	prev := &lockState{ownerID: "o", stopChan: make(chan struct{})}
	m.Store("ident", prev)

	w := newRenewWatchdog(&m, "ident", "ident")
	if w.state == nil || w.state.ownerID != "ident" {
		t.Fatalf("new state must be registered for ident, got %+v", w.state)
	}
	if w.state == prev {
		t.Fatal("new state must replace the previous one")
	}
	select {
	case <-prev.stopChan:
	default:
		t.Fatal("previous state must be stopped when swapped out (#33)")
	}
	if _, ok := m.Load("ident"); !ok {
		t.Fatal("new state must be present in the map")
	}
}

// TestRenewWatchdog_LostCleansUpState 回归 #257：锁/槽丢失导致 watchdog
// 退出时，状态表条目必须被删除——清理此前只在 Unlock/Release 路径，丢锁
// 场景通常不会再有成功 Unlock ⇒ 高基数锁键下 sync.Map 无界泄漏。
func TestRenewWatchdog_LostCleansUpState(t *testing.T) {
	var m sync.Map
	lost := make(chan struct{}, 1)
	w := newRenewWatchdog(&m, "leak-key", "owner")
	ticks := make(chan time.Time)
	w.interval = time.Hour
	w.ticks = ticks
	w.renew = func(context.Context) (bool, error) { return false, nil }
	w.onRetryErr = func(error) {}
	w.onLost = func() {
		select {
		case lost <- struct{}{}:
		default:
		}
	}
	w.onGaveUp = func(time.Duration) { t.Error("onGaveUp must not fire without maxLifetime") }
	w.startAutoRenew()

	sendTick(t, ticks)
	select {
	case <-lost:
	case <-time.After(3 * time.Second):
		t.Fatal("onLost must fire when renew reports (false, nil)")
	}
	waitDrained(t, w.state)
	if _, ok := m.Load("leak-key"); ok {
		t.Fatal("state entry must be removed when the watchdog exits after lock loss (#257)")
	}
}

// TestRenewWatchdog_GaveUpCleansUpState 回归 #257：达到 maxLifetime 放弃
// 续期退出时同样清理状态表（安全网触发后不会再有 Unlock 清理）。
func TestRenewWatchdog_GaveUpCleansUpState(t *testing.T) {
	var m sync.Map
	gaveUp := make(chan struct{}, 1)
	w := newRenewWatchdog(&m, "gaveup-key", "owner")
	ticks := make(chan time.Time)
	lifetime := make(chan time.Time)
	w.interval = time.Hour
	w.ticks = ticks
	w.lifetime = lifetime
	w.maxLifetime = 50 * time.Millisecond
	w.renew = func(context.Context) (bool, error) { return true, nil }
	w.onRetryErr = func(error) {}
	w.onLost = func() { t.Error("onLost must not fire while renewal succeeds") }
	w.onGaveUp = func(time.Duration) {
		select {
		case gaveUp <- struct{}{}:
		default:
		}
	}
	w.startAutoRenew()

	close(lifetime)
	select {
	case <-gaveUp:
	case <-time.After(3 * time.Second):
		t.Fatal("onGaveUp must fire at maxLifetime")
	}
	waitDrained(t, w.state)
	if _, ok := m.Load("gaveup-key"); ok {
		t.Fatal("state entry must be removed when the watchdog exits after max lifetime (#257)")
	}
}

// TestRenewWatchdog_CleanupKeepsReplacedState 身份校验（#257）：清理只删
// 「本 state 仍是 map 当前值」的条目；窗口期内新持有者已换入新 state 时，
// CompareAndDelete 必须失败，绝不误删新续期。
func TestRenewWatchdog_CleanupKeepsReplacedState(t *testing.T) {
	var m sync.Map
	w := newRenewWatchdog(&m, "raced-key", "old-owner")

	newState := &lockState{ownerID: "new-owner", stopChan: make(chan struct{})}
	m.Store("raced-key", newState)

	w.cleanupState()

	got, ok := m.Load("raced-key")
	if !ok {
		t.Fatal("cleanup must not delete a state installed by a newer holder (#257 identity check)")
	}
	if got.(*lockState) != newState {
		t.Fatal("cleanup must leave the newer holder's state untouched")
	}
	select {
	case <-newState.stopChan:
		t.Fatal("cleanup must not stop the newer holder's renewal")
	default:
	}
	w.cleanupState() // 幂等：仍不误删
	if got, ok := m.Load("raced-key"); !ok || got.(*lockState) != newState {
		t.Fatal("repeated cleanup must keep the newer holder's state")
	}
}

// --- P2-9：状态清理的 Load→CompareAndDelete 回填竞态 ---
//
// 修复前 stopRenewState/stopAutoRenew 用 LoadAndDelete 无条件取出当前值，
// ownerID 不匹配再 LoadOrStore 回填。窗口内若新状态被它自己的
// CompareAndDelete 清掉（watchdog 丢锁/放弃续期退出），旧状态会被永久回填
// ——sync.Map 残留一个已死状态的条目。修复后先 Load 校验归属、再
// CompareAndDelete，没有「取出再回填」路径。

// TestStopStateIfOwner_ReplacedThenRemovedLeavesNoResidue 确定性构造
// 「Load 之后、CompareAndDelete 之前」新状态换入、随后被自身清理删掉的交错：
// 旧会话的清理必须既不删/不停新状态，也不把旧状态回填进 map。
func TestStopStateIfOwner_ReplacedThenRemovedLeavesNoResidue(t *testing.T) {
	var m sync.Map
	oldState := &lockState{ownerID: "old-owner", stopChan: make(chan struct{})}
	m.Store("k", oldState)

	// 旧会话清理的第一步：Load + owner 校验（此时仍是旧状态）。
	loaded := loadOwnedState(&m, "k", "old-owner")
	if loaded != oldState {
		t.Fatalf("loadOwnedState = %v, want old state", loaded)
	}

	// --- gate：Load 之后、CompareAndDelete 之前 ---
	// 新会话换入自己的状态，随后该状态被新会话自己的 watchdog 清理删除
	// （丢锁/放弃续期退出）。旧实现下一步的 LoadOrStore 回填会在此后把
	// oldState 永久留在 map 里。
	newState := &lockState{ownerID: "new-owner", stopChan: make(chan struct{})}
	m.Store("k", newState)
	if !m.CompareAndDelete("k", newState) {
		t.Fatal("premise broken: new state must be removable by its own cleanup")
	}

	// 旧会话完成清理：CompareAndDelete 必须 miss（旧状态已不在 map 中），
	// 不得 stop 新状态，也不得写回任何旧条目。
	if deleteAndStopState(&m, "k", loaded) {
		t.Fatal("stale cleanup must not report success after its state was replaced")
	}
	if _, ok := m.Load("k"); ok {
		t.Fatalf("stale cleanup must not refill the removed state, map=%v", &m)
	}
	select {
	case <-oldState.stopChan:
		t.Fatal("stale cleanup must not stop the old state after it was superseded")
	default:
	}
	select {
	case <-newState.stopChan:
		t.Fatal("stale cleanup must not stop the newer state")
	default:
	}

	// 完整 helper 同样不得产生残留（owner 已不再持有 → no-op）。
	if stopStateIfOwner(&m, "k", "old-owner") {
		t.Fatal("stopStateIfOwner must be a no-op for a superseded owner")
	}
	if _, ok := m.Load("k"); ok {
		t.Fatalf("stopStateIfOwner must leave no residue, map=%v", &m)
	}
}

// TestStopStateIfOwner_StopsOnlyCurrentOwner 归属命中的正常路径：删条目、
// 停 watchdog；owner 不匹配则一律原样保留。
func TestStopStateIfOwner_StopsOnlyCurrentOwner(t *testing.T) {
	var m sync.Map
	cur := &lockState{ownerID: "owner-b", stopChan: make(chan struct{})}
	m.Store("k", cur)

	if stopStateIfOwner(&m, "k", "owner-a") {
		t.Fatal("mismatched owner must not stop/delete the current state")
	}
	if got, ok := m.Load("k"); !ok || got.(*lockState) != cur {
		t.Fatal("mismatched owner must leave the current state untouched")
	}
	select {
	case <-cur.stopChan:
		t.Fatal("mismatched owner must not stop the current watchdog")
	default:
	}

	if !stopStateIfOwner(&m, "k", "owner-b") {
		t.Fatal("matching owner must stop and delete its own state")
	}
	if _, ok := m.Load("k"); ok {
		t.Fatal("matching owner cleanup must remove the state entry")
	}
	select {
	case <-cur.stopChan:
	default:
		t.Fatal("matching owner cleanup must stop the watchdog")
	}
}

// TestSemaphore_StopAutoRenew_KeepsNewSessionState 钉住 Semaphore 走同一份
// P2-9 实现：旧会话 token 的 stopAutoRenew 不得停/删新会话状态。
func TestSemaphore_StopAutoRenew_KeepsNewSessionState(t *testing.T) {
	s := NewSemaphore(nil, "sem:stop-state", 1, time.Minute)

	oldState := &lockState{ownerID: "old-token", stopChan: make(chan struct{})}
	newState := &lockState{ownerID: "new-token", stopChan: make(chan struct{})}
	s.sessions.Store("a", newState)

	s.stopAutoRenew("a", "old-token")
	if got, ok := s.sessions.Load("a"); !ok || got.(*lockState) != newState {
		t.Fatal("stale token must not remove the new session's watchdog state")
	}
	select {
	case <-newState.stopChan:
		t.Fatal("stale token must not stop the new session's watchdog")
	default:
	}

	// 本代 token 才能停掉自己的状态。
	s.stopAutoRenew("a", "new-token")
	if _, ok := s.sessions.Load("a"); ok {
		t.Fatal("own token must remove the session state entry")
	}
	select {
	case <-newState.stopChan:
	default:
		t.Fatal("own token must stop the session watchdog")
	}
	select {
	case <-oldState.stopChan:
		t.Fatal("unrelated old state must not be stopped")
	default:
	}
}
