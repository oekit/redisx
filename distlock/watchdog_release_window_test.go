package distlock

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// --- 正常 Unlock/Release 窗口不得误触发 onLockLost/onSlotLost ---

// TestRenewWatchdog_ReleasingWindowDoesNotFireLost 可控 tick 驱动：
// state 标记 releasing 后，续期返回 (false, nil) 属于正常释放窗口——不得
// 触发 onLost，watchdog 保持存活（释放失败恢复后还能继续续期）。清除
// releasing 后再次续期失败才真正触发 onLost 并退出。
func TestRenewWatchdog_ReleasingWindowDoesNotFireLost(t *testing.T) {
	var m sync.Map
	w := newRenewWatchdog(&m, "k", "owner")
	ticks := make(chan time.Time)
	lifetime := make(chan time.Time)
	renewed := make(chan struct{}, 3)
	var calls, lost atomic.Int64
	w.interval = time.Hour
	w.ticks = ticks
	w.lifetime = lifetime
	w.renew = func(context.Context) (bool, error) {
		n := calls.Add(1)
		renewed <- struct{}{}
		return n != 1 && n != 3, nil
	}
	w.onRetryErr = func(error) { t.Error("onRetryErr must not fire") }
	w.onLost = func() { lost.Add(1) }
	w.onGaveUp = func(time.Duration) { t.Error("onGaveUp must not fire") }
	w.startAutoRenew()
	t.Cleanup(func() {
		stopState(w.state)
		waitDrained(t, w.state)
	})

	st := markStateReleasing(&m, "k", "owner")
	if st == nil {
		t.Fatal("markStateReleasing should mark registered owned state")
	}

	// tick #1：renew false，但处于 releasing 窗口 ⇒ 不回调、不退出
	sendTick(t, ticks)
	<-renewed
	// tick #2：renew true，证明 goroutine 仍存活并继续消费 tick
	sendTick(t, ticks)
	<-renewed
	if got := lost.Load(); got != 0 {
		t.Fatalf("onLost fired %d times inside normal release window, want 0", got)
	}
	select {
	case <-w.state.drained:
		t.Fatal("watchdog exited during normal release window; failed Unlock would stop renewal")
	default:
	}

	// 模拟 Unlock 通信失败恢复 releasing 标记：随后的真实丢锁必须正常回调
	clearStateReleasing(st)
	sendTick(t, ticks) // tick #3：renew false 且 releasing=false ⇒ 真正 onLost
	<-renewed
	waitDrained(t, w.state)
	if got := lost.Load(); got != 1 {
		t.Fatalf("onLost fired %d times after releasing cleared, want 1", got)
	}
	if _, ok := m.Load("k"); ok {
		t.Fatal("state entry must be cleaned after real lock loss")
	}
}

// TestRenewWatchdog_MaxLifetimeReleasingDoesNotFireGaveUp 安全网到点与正常
// Unlock/Release 窗口重叠时不得触发 onGaveUp/onLockLost；状态静默摘除。
func TestRenewWatchdog_MaxLifetimeReleasingDoesNotFireGaveUp(t *testing.T) {
	var m sync.Map
	w := newRenewWatchdog(&m, "k", "owner")
	lifetime := make(chan time.Time)
	var gaveUps atomic.Int64
	w.interval = time.Hour
	w.ticks = make(chan time.Time)
	w.lifetime = lifetime
	w.maxLifetime = time.Millisecond
	w.renew = func(context.Context) (bool, error) { return true, nil }
	w.onRetryErr = func(error) {}
	w.onLost = func() { t.Error("onLost must not fire on max lifetime") }
	w.onGaveUp = func(time.Duration) { gaveUps.Add(1) }
	w.startAutoRenew()

	if st := markStateReleasing(&m, "k", "owner"); st == nil {
		t.Fatal("markStateReleasing should mark registered owned state")
	}
	close(lifetime)
	waitDrained(t, w.state)
	if got := gaveUps.Load(); got != 0 {
		t.Fatalf("onGaveUp fired %d times inside normal release window, want 0", got)
	}
	if _, ok := m.Load("k"); ok {
		t.Fatal("releasing state must be discarded silently when max lifetime fires")
	}
}

// TestRenewWatchdog_MaxLifetimeRechecksOwner 旧 state 已被新持有者替换时，
// 到点不得触发 onGaveUp（否则旧代安全网误报新持有者丢锁）。
func TestRenewWatchdog_MaxLifetimeRechecksOwner(t *testing.T) {
	var m sync.Map
	w := newRenewWatchdog(&m, "k", "old-owner")
	lifetime := make(chan time.Time)
	var gaveUps atomic.Int64
	w.interval = time.Hour
	w.ticks = make(chan time.Time)
	w.lifetime = lifetime
	w.maxLifetime = time.Millisecond
	w.renew = func(context.Context) (bool, error) { return true, nil }
	w.onRetryErr = func(error) {}
	w.onLost = func() { t.Error("onLost must not fire on max lifetime") }
	w.onGaveUp = func(time.Duration) { gaveUps.Add(1) }
	w.startAutoRenew()

	newState := &lockState{ownerID: "new-owner", stopChan: make(chan struct{})}
	m.Store("k", newState)
	close(lifetime)
	waitDrained(t, w.state)
	if got := gaveUps.Load(); got != 0 {
		t.Fatalf("stale watchdog fired onGaveUp %d times after owner replaced, want 0", got)
	}
	if got, ok := m.Load("k"); !ok || got.(*lockState) != newState {
		t.Fatal("stale watchdog must not remove the newer owner's state")
	}
	select {
	case <-newState.stopChan:
		t.Fatal("stale watchdog must not stop the newer owner's watchdog")
	default:
	}
}

// scriptGateHook 按脚本 SHA 注入确定性时序：blockSHA 在脚本执行后卡住
// （释放已落地、Unlock/Release 尚未清 state 的窗口）；failSHA 返回注入错误；
// renewSHA 统计续期次数并在第二次续期完成时关闭 renewTwo。
type scriptGateHook struct {
	blockSHA string
	entered  chan struct{}
	gate     chan struct{}
	failSHA  string
	renewSHA string

	blockOnce sync.Once
	failOnce  sync.Once
	renewOnce sync.Once

	renewCount atomic.Int32
	renewTwo   chan struct{}
}

func (h *scriptGateHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *scriptGateHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() != "evalsha" {
			return next(ctx, cmd)
		}
		args := cmd.Args()
		if len(args) < 2 {
			return next(ctx, cmd)
		}
		sha, _ := args[1].(string)
		if h.renewSHA != "" && sha == h.renewSHA {
			err := next(ctx, cmd)
			if h.renewCount.Add(1) == 2 && h.renewTwo != nil {
				h.renewOnce.Do(func() { close(h.renewTwo) })
			}
			return err
		}
		if h.failSHA != "" && sha == h.failSHA {
			fail := false
			h.failOnce.Do(func() { fail = true })
			if fail {
				return errors.New("injected script failure")
			}
		}
		if h.blockSHA != "" && sha == h.blockSHA {
			block := false
			h.blockOnce.Do(func() { block = true })
			if block {
				err := next(ctx, cmd)
				close(h.entered)
				<-h.gate
				return err
			}
		}
		return next(ctx, cmd)
	}
}

func (h *scriptGateHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// TestLocker_UnlockWindowDoesNotFireOnLockLost 端到端：Unlock 的删除脚本已
// 落地、尚未 stopRenewState 的窗口内 watchdog 续期必返回 false；修复前
// onLockLost 被误触发，修复后必须保持静默且 watchdog 存活到 Unlock 收尾。
func TestLocker_UnlockWindowDoesNotFireOnLockLost(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	lost := make(chan struct{}, 1)
	l := NewRedisLocker(c,
		WithAutoRenew(),
		WithRenewInterval(5*time.Millisecond),
		WithMaxAutoRenew(-1),
		WithOnLockLost(func(string) {
			select {
			case lost <- struct{}{}:
			default:
			}
		}),
	)
	ctx := context.Background()
	ownerID, err := l.Lock(ctx, "release-window", time.Minute, time.Second)
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}
	st := watchdogState(t, &l.locks, "release-window")
	if err := unlockScript.Load(ctx, c).Err(); err != nil {
		t.Fatalf("preload unlock script: %v", err)
	}
	if err := renewScript.Load(ctx, c).Err(); err != nil {
		t.Fatalf("preload renew script: %v", err)
	}
	hook := &scriptGateHook{
		blockSHA: unlockScript.Hash(),
		entered:  make(chan struct{}),
		gate:     make(chan struct{}),
		renewSHA: renewScript.Hash(),
		renewTwo: make(chan struct{}),
	}
	c.AddHook(hook)

	unlockDone := make(chan error, 1)
	go func() { unlockDone <- l.Unlock(ctx, "release-window", ownerID) }()
	waitSignal(t, hook.entered, "unlock script to execute and block before stopRenewState")
	if mr.Exists("lock:release-window") {
		t.Fatal("premise broken: unlock DEL did not take effect before gate")
	}

	select {
	case <-lost:
		t.Fatal("onLockLost fired during normal Unlock window")
	case <-hook.renewTwo:
		// 两次续期尝试都在 releasing 窗口内被静默忽略，watchdog 仍存活
	case <-time.After(3 * time.Second):
		t.Fatal("watchdog stopped during Unlock window (onLockLost may have fired or goroutine exited)")
	}

	close(hook.gate)
	select {
	case err := <-unlockDone:
		if err != nil {
			t.Fatalf("Unlock: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Unlock did not return after gate release")
	}
	waitDrained(t, st)
	select {
	case <-lost:
		t.Fatal("onLockLost fired during normal Unlock flow")
	default:
	}
}

// TestSemaphore_ReleaseWindowDoesNotFireOnSlotLost 端到端：Release ZREM 落地
// 后、stopAutoRenew 前的窗口内续期返回 false，不得触发 onSlotLost。
func TestSemaphore_ReleaseWindowDoesNotFireOnSlotLost(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	lost := make(chan string, 1)
	s := NewSemaphore(c, "sem:release-window", 1, time.Minute,
		WithSemaphoreAutoRenew(),
		WithSemaphoreRenewInterval(5*time.Millisecond),
		WithSemaphoreMaxAutoRenew(-1),
		WithSemaphoreOnLockLost(func(id string) {
			select {
			case lost <- id:
			default:
			}
		}),
	)
	ctx := context.Background()
	if ok, err := s.Acquire(ctx, "a"); err != nil || !ok {
		t.Fatalf("Acquire: ok=%v err=%v", ok, err)
	}
	st := watchdogState(t, &s.sessions, "a")
	if err := semaphoreReleaseScript.Load(ctx, c).Err(); err != nil {
		t.Fatalf("preload release script: %v", err)
	}
	if err := semaphoreRenewScript.Load(ctx, c).Err(); err != nil {
		t.Fatalf("preload renew script: %v", err)
	}
	hook := &scriptGateHook{
		blockSHA: semaphoreReleaseScript.Hash(),
		entered:  make(chan struct{}),
		gate:     make(chan struct{}),
		renewSHA: semaphoreRenewScript.Hash(),
		renewTwo: make(chan struct{}),
	}
	c.AddHook(hook)

	releaseDone := make(chan error, 1)
	go func() { releaseDone <- s.Release(ctx, "a") }()
	waitSignal(t, hook.entered, "release script to execute and block before stopAutoRenew")
	if members, _ := mr.ZMembers("sem:release-window"); len(members) != 0 {
		t.Fatalf("premise broken: release ZREM did not take effect before gate, members=%v", members)
	}

	select {
	case <-lost:
		t.Fatal("onSlotLost fired during normal Release window")
	case <-hook.renewTwo:
	case <-time.After(3 * time.Second):
		t.Fatal("watchdog stopped during Release window (onSlotLost may have fired or goroutine exited)")
	}

	close(hook.gate)
	select {
	case err := <-releaseDone:
		if err != nil {
			t.Fatalf("Release: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Release did not return after gate release")
	}
	waitDrained(t, st)
	select {
	case id := <-lost:
		t.Fatalf("onSlotLost fired for %q during normal Release flow", id)
	default:
	}
}

// TestLocker_UnlockFailureRestoresReleasing Unlock 发包失败必须恢复
// releasing 标记：watchdog 继续续期兜底；之后真正丢锁仍能触发 onLockLost。
func TestLocker_UnlockFailureRestoresReleasing(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	lost := make(chan string, 1)
	l := NewRedisLocker(c,
		WithAutoRenew(),
		WithRenewInterval(5*time.Millisecond),
		WithMaxAutoRenew(-1),
		WithOnLockLost(func(key string) {
			select {
			case lost <- key:
			default:
			}
		}),
	)
	ctx := context.Background()
	ownerID, err := l.Lock(ctx, "fail-unlock", time.Minute, time.Second)
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}
	st := watchdogState(t, &l.locks, "fail-unlock")
	if err := unlockScript.Load(ctx, c).Err(); err != nil {
		t.Fatalf("preload unlock script: %v", err)
	}
	hook := &scriptGateHook{failSHA: unlockScript.Hash()}
	c.AddHook(hook)

	if err := l.Unlock(ctx, "fail-unlock", ownerID); err == nil {
		t.Fatal("injected unlock failure must be returned")
	}
	// 锁仍在：直接删掉 Redis key，watchdog 下一 tick 续期失败应触发 onLost
	// （若 releasing 未恢复，claimExit 会一直静默跳过、此处超时）。
	if !mr.Del("lock:fail-unlock") {
		t.Fatal("premise broken: lock key missing")
	}
	select {
	case <-lost:
	case <-time.After(3 * time.Second):
		t.Fatal("onLockLost did not fire after failed Unlock restored releasing (lock truly lost)")
	}
	waitDrained(t, st)
}

// TestSemaphore_ReleaseFailureRestoresReleasing Release 发包失败必须恢复
// releasing 标记：之后真正丢槽仍能触发 onSlotLost。
func TestSemaphore_ReleaseFailureRestoresReleasing(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	lost := make(chan string, 1)
	s := NewSemaphore(c, "sem:fail-release", 1, time.Minute,
		WithSemaphoreAutoRenew(),
		WithSemaphoreRenewInterval(5*time.Millisecond),
		WithSemaphoreMaxAutoRenew(-1),
		WithSemaphoreOnLockLost(func(id string) {
			select {
			case lost <- id:
			default:
			}
		}),
	)
	ctx := context.Background()
	if ok, err := s.Acquire(ctx, "a"); err != nil || !ok {
		t.Fatalf("Acquire: ok=%v err=%v", ok, err)
	}
	st := watchdogState(t, &s.sessions, "a")
	if err := semaphoreReleaseScript.Load(ctx, c).Err(); err != nil {
		t.Fatalf("preload release script: %v", err)
	}
	hook := &scriptGateHook{failSHA: semaphoreReleaseScript.Hash()}
	c.AddHook(hook)

	if err := s.Release(ctx, "a"); err == nil {
		t.Fatal("injected release failure must be returned")
	}
	// 槽仍在：直接删 ZSET key，下次续期失败应触发 onSlotLost（releasing
	// 未恢复则被静默跳过、超时失败）。
	if !mr.Del("sem:fail-release") {
		t.Fatal("premise broken: zset key missing")
	}
	select {
	case id := <-lost:
		if id != "a" {
			t.Fatalf("onSlotLost got %q, want a", id)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("onSlotLost did not fire after failed Release restored releasing (slot truly lost)")
	}
	waitDrained(t, st)
}
