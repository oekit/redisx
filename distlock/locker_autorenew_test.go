package distlock

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// --- M3: 自动续期最大生命周期 ---

// TestWithMaxAutoRenew 验证选项注入。
func TestWithMaxAutoRenew(t *testing.T) {
	l := NewRedisLocker(nil, WithMaxAutoRenew(30*time.Second))
	if l.maxAutoRenew != 30*time.Second {
		t.Errorf("expected 30s, got %v", l.maxAutoRenew)
	}
}

// TestStartAutoRenew_MaxLifetimeDefaultIsTenTTL 验证未设置 WithMaxAutoRenew 时
// 默认取 10×ttl（懒计算逻辑经由 startAutoRenew 内部，不直接暴露字段）。
// 这里只验证负值 = 不限制的选项语义被原样保留。
func TestStartAutoRenew_MaxLifetimeUnlimited(t *testing.T) {
	l := NewRedisLocker(nil, WithMaxAutoRenew(-1*time.Second))
	if l.maxAutoRenew >= 0 {
		t.Errorf("expected negative (unlimited), got %v", l.maxAutoRenew)
	}
}

// TestAutoRenew_MaxLifetimeExpiry 回归测试（M3，#39 补强）：忘记 Unlock 时，
// 续期 goroutine 必须在最大生命周期后退出，锁在 TTL 后自然过期 ——
// 此前 context.Background() 无限续期 = 永久锁 + goroutine 泄漏。
//
// #39 补强说明：本用例此前用 miniredis 的 FastForward 推进时钟，而 FastForward
// 会直接删掉过期 key ⇒ 续期 goroutine 随后因 key 不存在而退出 ⇒
// 「安全网是死代码」的实现同样能通过本用例（假绿）。
// 现在改用 ClockTTL + drained：安全网到点由 drained 关闭确定（修复前计时器
// 被提前 Stop ⇒ drained 永不关闭 ⇒ 3s 超时红）；随后 SetTime 前推虚拟时钟，
// 续期已停 ⇒ TTL 立即耗尽 ⇒ key 过期 ⇒ 用例绿。全程不依赖真实 TTL 倒计时。
func TestAutoRenew_MaxLifetimeExpiry(t *testing.T) {
	mr := miniredis.RunT(t)
	mr.ClockTTL(true) // TTL 随真实时钟递减（不再依赖 FastForward 删 key）
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer c.Close()

	l := NewRedisLocker(c,
		WithAutoRenew(),
		WithRenewInterval(50*time.Millisecond),
		// 220ms 刻意不是续期间隔的整数倍：计时器到期时刻落在两个 tick 之间，
		// 避免 select 在「tick 与寿命计时器同时就绪」时随机取到 tick 而多续一次。
		WithMaxAutoRenew(220*time.Millisecond),
	)
	ctx := context.Background()

	ownerID, err := l.Lock(ctx, "m3-key", 300*time.Millisecond, time.Second)
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}
	st := watchdogState(t, &l.locks, "m3-key")
	if !mr.Exists("lock:m3-key") {
		t.Fatal("expected lock key to exist")
	}

	// 安全网到点的确定性判据：drained 关闭 = 220ms 计时器真的触发、续期
	// goroutine 已退出且在途续期已返回。若 #39 回归（计时器被提前 Stop），
	// drained 永不关闭 → 3s 超时失败（原实现靠 Sleep(900ms) 等真实 TTL）。
	waitDrained(t, st)

	// 续期已停：把 miniredis 虚拟时钟前推越过一个 TTL（ClockTTL 在数据库
	// 访问时结算），key 立即到期——不再依赖墙钟流逝，慢调度不会假失败。
	mr.SetTime(time.Now().Add(2 * time.Second))
	if mr.Exists("lock:m3-key") {
		t.Error("expected lock to expire after max auto-renew lifetime (renewal must stop)")
	}

	// 后续 Unlock 仍应安全：锁已过期（Lua 返回 0）⇒ 显式 ErrLockNotHeld
	//（#115，修复前脚本返回值被丢弃 ⇒ 假 nil），且不误删他人锁、状态可清理。
	if uerr := l.Unlock(ctx, "m3-key", ownerID); !errors.Is(uerr, ErrLockNotHeld) {
		t.Errorf("Unlock after expiry must report ErrLockNotHeld (#115), got %v", uerr)
	}
}

// TestAutoRenew_MaxLifetimeStopsRenewal 回归测试（#39）：安全网到期后，
// 续期 goroutine 必须真正退出 —— 不再向 Redis 发起续期命令。
//
// 这条断言直接盯「goroutine 是否还活着」，与「key 是否过期」正交：
// 修复前计时器在 startAutoRenew 返回瞬间就被 defer Stop ⇒ 安全网永不触发 ⇒
// 续期命令持续发出 ⇒ 本用例红。
//
// 确定性判据（原实现 Sleep(500ms) 取基线 + Sleep(300ms) 等值断言）：
// 等 [lockState.drained] 关闭——它只在 watchdog goroutine 的所有退出分支
// 生效，关闭即「安全网已触发、goroutine 已退出、在途续期已返回」。若计时器
// 被提前 Stop（#39 缺陷），drained 永不关闭 → 3s 超时失败。
func TestAutoRenew_MaxLifetimeStopsRenewal(t *testing.T) {
	mr := miniredis.RunT(t)
	mr.ClockTTL(true)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer c.Close()

	l := NewRedisLocker(c,
		WithAutoRenew(),
		WithRenewInterval(50*time.Millisecond),
		WithMaxAutoRenew(220*time.Millisecond),
	)
	ctx := context.Background()

	if _, err := l.Lock(ctx, "renew-stop-key", time.Second, time.Second); err != nil {
		t.Fatalf("Lock: %v", err)
	}
	st := watchdogState(t, &l.locks, "renew-stop-key")

	waitDrained(t, st) // 安全网到期 ⇒ goroutine 退出（在途续期已返回，计数不再变化）
	if _, ok := l.locks.Load("renew-stop-key"); ok {
		t.Error("state entry must be removed when the watchdog exits after max lifetime (#257)")
	}
}

// TestAutoRenew_UnlimitedKeepsLock 验证负值 = 不限制（兼容旧行为）：
// 续期持续在转、锁始终被保活。
//
// 确定性判据（原实现 300ms 循环每 20ms 断言 key 存在）：等两次续期命令
// 真正到达 Redis（计数增长），断言锁仍在且 TTL 被刷新回满值，状态表的
// watchdog 仍在——「持续续期」不再依赖固定观察窗。miniredis 的 TTL 默认
// 不随墙钟递减，固定窗口内的 Exists 断言本就无法区分「续期生效」与
// 「key 还没被清理」。
func TestAutoRenew_UnlimitedKeepsLock(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer c.Close()

	l := NewRedisLocker(c,
		WithAutoRenew(),
		WithRenewInterval(20*time.Millisecond),
		WithMaxAutoRenew(-1*time.Second), // 不限制
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ownerID, err := l.Lock(ctx, "unlimited-key", 200*time.Millisecond, time.Second)
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}
	st := watchdogState(t, &l.locks, "unlimited-key")

	first := mr.CommandCount()
	waitCommandCountAbove(t, mr, first)
	if !mr.Exists("lock:unlimited-key") {
		t.Fatal("expected lock to be kept alive with unlimited renew (negative option)")
	}
	if ttl := mr.TTL("lock:unlimited-key"); ttl != 200*time.Millisecond {
		t.Fatalf("auto renew must refresh the lock TTL back to 200ms, got %v", ttl)
	}
	second := mr.CommandCount()
	waitCommandCountAbove(t, mr, second) // 续期持续在转，未到安全网
	if _, ok := l.locks.Load("unlimited-key"); !ok {
		t.Fatal("watchdog state must stay registered under unlimited auto renew")
	}

	// 收尾：解锁并等待续期 goroutine 退出，避免泄漏影响后续测试
	if uerr := l.Unlock(ctx, "unlimited-key", ownerID); uerr != nil {
		t.Errorf("Unlock: %v", uerr)
	}
	waitDrained(t, st)
}

// --- M4: Unlock 的 LoadAndDelete-first 竞态修复 ---

// TestLocker_StaleOwnerUnlockDoesNotDeleteNewState 回归测试（M4）：
// 陈旧持有者 Unlock（LoadAndDelete 已把新持有者状态取出）后必须回填，
// 新持有者的续期状态不得丢失或被误杀。
func TestLocker_StaleOwnerUnlockDoesNotDeleteNewState(t *testing.T) {
	l := NewRedisLocker(nil, WithAutoRenew(), WithGracefulDegradation())

	newOwnerState := &lockState{ownerID: "owner-B", stopChan: make(chan struct{})}
	l.locks.Store("test-key", newOwnerState)

	// 陈旧持有者 A 解锁
	_ = l.Unlock(context.TODO(), "test-key", "owner-A")

	// 新持有者 B 的状态必须被回填且未被停止
	val, ok := l.locks.Load("test-key")
	if !ok {
		t.Fatal("expected new owner's state to be restored after stale Unlock")
	}
	if val.(*lockState) != newOwnerState {
		t.Error("expected exactly the new owner's state to be restored")
	}
	select {
	case <-newOwnerState.stopChan:
		t.Error("stale Unlock must not close new owner's stopChan")
	default:
	}

	// 真正的持有者 B 解锁后状态才被清理
	_ = l.Unlock(context.TODO(), "test-key", "owner-B")
	if _, ok := l.locks.Load("test-key"); ok {
		t.Error("expected state removed after real owner's Unlock")
	}
	select {
	case <-newOwnerState.stopChan:
	default:
		t.Error("expected stopChan closed after real owner's Unlock")
	}
}

// TestLocker_StaleUnlockDoesNotOverwriteThirdState 验证 M4 修复的回填约束：
// 陈旧持有者 LoadAndDelete 与回填之间若已有第三个状态存入（他人重新获锁），
// 回填不得覆盖第三个状态（LoadOrStore 语义）。
func TestLocker_StaleUnlockDoesNotOverwriteThirdState(t *testing.T) {
	l := NewRedisLocker(nil, WithAutoRenew(), WithGracefulDegradation())

	staleState := &lockState{ownerID: "owner-A", stopChan: make(chan struct{})}
	l.locks.Store("test-key", staleState)

	// 模拟竞态窗口：直接调用底层的 LoadAndDelete（模拟 Unlock 第一步）
	v, ok := l.locks.LoadAndDelete("test-key")
	if !ok || v.(*lockState) != staleState {
		t.Fatal("expected to load stale state")
	}

	// 窗口期内第三个持有者存入新状态
	thirdState := &lockState{ownerID: "owner-C", stopChan: make(chan struct{})}
	l.locks.Store("test-key", thirdState)

	// 陈旧持有者的回填路径（Unlock 内部用 LoadOrStore）——
	// 通过 Unlock 触发完整路径：此时 ownerID 匹配的是我们取出的 staleState
	_ = l.Unlock(context.TODO(), "test-key", "owner-A")

	// 第三个状态必须原样保留
	val, ok := l.locks.Load("test-key")
	if !ok {
		t.Fatal("expected third state to survive stale Unlock's restore")
	}
	if val.(*lockState) != thirdState {
		t.Error("expected third state not to be overwritten by stale restore")
	}
	select {
	case <-thirdState.stopChan:
		t.Error("third owner's renewal must not be stopped by stale Unlock")
	default:
	}
}

// TestLocker_StaleUnlockRace 验证多 goroutine 并发陈旧 Unlock 时状态不被误杀
// （-race 覆盖，M4 回归）。
func TestLocker_StaleUnlockRace(t *testing.T) {
	l := NewRedisLocker(nil, WithAutoRenew(), WithGracefulDegradation())
	ctx := context.TODO()

	newOwnerState := &lockState{ownerID: "owner-B", stopChan: make(chan struct{})}
	l.locks.Store("race-key", newOwnerState)

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = l.Unlock(ctx, "race-key", "stale-owner")
		}()
	}
	wg.Wait()

	// 所有陈旧 Unlock 结束后：新持有者状态必须仍然在（回填保持）且未被停止
	val, ok := l.locks.Load("race-key")
	if !ok {
		t.Fatal("expected new owner's state to survive concurrent stale unlocks")
	}
	if val.(*lockState) != newOwnerState {
		t.Error("expected restored state to be the new owner's state")
	}
	select {
	case <-newOwnerState.stopChan:
		t.Error("new owner's renewal must not be stopped by stale unlocks")
	default:
	}

	// 真正持有者解锁收尾
	_ = l.Unlock(ctx, "race-key", "owner-B")
}

// --- #257：锁丢失/放弃续期回调与状态表清理 ---

// TestAutoRenew_OnLockLostCallbackAndStateCleanup 端到端回归 #257：外部删除
// 锁键（Redis 故障/逐出/他人接管）后，watchdog 必须（a）触发 WithOnLockLost
// 回调且 key 为业务 key；（b）以 CompareAndDelete 把 l.locks 中的条目清掉，
// 不再依赖永远不会再发生的 Unlock。
func TestAutoRenew_OnLockLostCallbackAndStateCleanup(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })

	lost := make(chan string, 1)
	l := NewRedisLocker(c,
		WithAutoRenew(),
		WithRenewInterval(10*time.Millisecond),
		WithOnLockLost(func(key string) {
			select {
			case lost <- key:
			default:
			}
		}),
	)
	ctx := context.Background()

	if _, err := l.Lock(ctx, "lost-cb-key", time.Minute, time.Second); err != nil {
		t.Fatalf("Lock: %v", err)
	}
	// 外部删除锁键：下一次续期得到 (false, nil) ⇒ onLost 分支。
	if !mr.Del("lock:lost-cb-key") {
		t.Fatal("expected lock key to be deleted from miniredis")
	}

	select {
	case key := <-lost:
		if key != "lost-cb-key" {
			t.Fatalf("WithOnLockLost must receive the business key, got %q", key)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("WithOnLockLost must fire when renewal reports lock loss")
	}

	waitForCond(t, 3*time.Second, "l.locks entry must be cleaned when watchdog exits after lock loss (#257)", func() bool {
		_, ok := l.locks.Load("lost-cb-key")
		return !ok
	})
}

// TestAutoRenew_OnLockLostCallback_GaveUp 端到端回归 #257：达到
// WithMaxAutoRenew 上限主动放弃续期时同样触发 WithOnLockLost（锁将在 TTL
// 后过期，调用方不得再假设自己持有），并清理 l.locks 条目。
func TestAutoRenew_OnLockLostCallback_GaveUp(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })

	gaveUp := make(chan string, 1)
	l := NewRedisLocker(c,
		WithAutoRenew(),
		WithRenewInterval(10*time.Millisecond),
		WithMaxAutoRenew(60*time.Millisecond),
		WithOnLockLost(func(key string) {
			select {
			case gaveUp <- key:
			default:
			}
		}),
	)
	ctx := context.Background()

	ownerID, err := l.Lock(ctx, "gaveup-cb-key", time.Minute, time.Second)
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}

	select {
	case key := <-gaveUp:
		if key != "gaveup-cb-key" {
			t.Fatalf("WithOnLockLost must receive the business key on gave-up, got %q", key)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("WithOnLockLost must fire when max auto-renew lifetime is reached")
	}

	waitForCond(t, 3*time.Second, "l.locks entry must be cleaned when watchdog exits after max lifetime (#257)", func() bool {
		_, ok := l.locks.Load("gaveup-cb-key")
		return !ok
	})

	// 收尾：锁仍在（尚未到 TTL），Unlock 正常删除；不得因状态已清而报错。
	if err := l.Unlock(ctx, "gaveup-cb-key", ownerID); err != nil {
		t.Fatalf("Unlock after gave-up: %v", err)
	}
}
