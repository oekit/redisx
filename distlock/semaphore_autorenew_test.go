package distlock

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/oekit/logx"
	pkgdistlock "github.com/oekit/pkg/distlock"
	"github.com/redis/go-redis/v9"
)

// newAutoRenewSemaphore 构造开启自动续期的信号量。watchdog 的 ticker 走墙钟
// （生产路径），槽位过期语义走可注入的 s.now——测试按需把它替换成
// [fakeClock] 并推进逻辑时间，或注入 tick/lifetime 驱动 watchdog 单测。
func newAutoRenewSemaphore(t *testing.T, key string, max int, slotTTL, renewInterval, maxLifetime time.Duration, lg logx.Logger) (*Semaphore, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	opts := []SemaphoreOption{
		WithSemaphoreAutoRenew(),
		WithSemaphoreRenewInterval(renewInterval),
		WithSemaphoreMaxAutoRenew(maxLifetime),
	}
	if lg != nil {
		opts = append(opts, WithSemaphoreLogger(lg))
	}
	return NewSemaphore(c, key, max, slotTTL, opts...), mr
}

// TestSemaphore_AutoRenew_KeepsSlot 验收判据①：长任务（远超 slotTTL）期间
// watchdog 持续续期保槽。
//
// 确定性替代（原实现 Sleep(700ms) 后断言 b 抢不到）：注入可推进时钟，逻辑
// 时间一步步越过多个 slotTTL；每一步都等 watchdog 把 score 刷新到
// 「新基准 + slotTTL」再推进（进度同步，非固定睡眠）。若续期停摆，
// waitSlotScore 超时即失败；最终 b 抢不到 + score 仍在未来，证明槽位跨越
// 远超原过期点的逻辑时间仍被持有。
func TestSemaphore_AutoRenew_KeepsSlot(t *testing.T) {
	const (
		slotTTL = 1 * time.Second
		key     = "sem:ar-keep"
	)
	// 关闭安全网：本用例只钉「续期保活」，安全网另有专门用例；避免默认
	// 10×slotTTL 的墙钟计时器在极端调度停顿下先退出。
	s, mr := newAutoRenewSemaphore(t, key, 1, slotTTL, 10*time.Millisecond, -1, nil)
	clock := newFakeClock(time.Now())
	s.now = clock.Now
	ctx := context.Background()

	if ok, err := s.Acquire(ctx, "a"); err != nil || !ok {
		t.Fatalf("acquire a: ok=%v err=%v", ok, err)
	}

	// 逻辑时间推进 3.5s（> 3×slotTTL）；步长 500ms < slotTTL，保证每次
	// renew 时旧 score 仍在有效期内（观测的是「续期保活」而非「过期竞速」），
	// 且对墙钟停顿的容忍度为 slotTTL（1s）。
	for i := 0; i < 7; i++ {
		clock.Advance(500 * time.Millisecond)
		waitSlotScore(t, mr, key, "a", clock.Now().Add(slotTTL).UnixMilli())
	}

	score, err := mr.ZScore(key, "a")
	if err != nil || int64(score) <= clock.Now().UnixMilli() {
		t.Fatalf("slot must stay ahead of logical now after auto renew, score=%v now=%d err=%v",
			score, clock.Now().UnixMilli(), err)
	}
	if ok, err := s.Acquire(ctx, "b"); err != nil {
		t.Fatalf("acquire b: %v", err)
	} else if ok {
		t.Error("slot must stay held past the original expiry (auto renew keeps the slot)")
	}

	// Release 后立即让位（watchdog 已停、槽位真实释放）。
	st := watchdogState(t, &s.sessions, "a")
	if err := s.Release(ctx, "a"); err != nil {
		t.Fatalf("release a: %v", err)
	}
	waitDrained(t, st)
	if ok, err := s.Acquire(ctx, "b"); err != nil || !ok {
		t.Fatalf("acquire b after release: ok=%v err=%v", ok, err)
	}
	stB := watchdogState(t, &s.sessions, "b")
	if err := s.Release(ctx, "b"); err != nil {
		t.Fatalf("release b: %v", err)
	}
	waitDrained(t, stB)
}

// TestSemaphore_NoAutoRenew_SlotExpires 负对照：不开自动续期时同样的逻辑
// 时间窗口内槽位过期被回收——判据①的绿必须来自续期本身，而非测试窗口巧合。
// 注入时钟推进越过 slotTTL，无需 sleep。
func TestSemaphore_NoAutoRenew_SlotExpires(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	const slotTTL = 300 * time.Millisecond
	s := NewSemaphore(c, "sem:ar-neg", 1, slotTTL)
	clock := newFakeClock(time.Now())
	s.now = clock.Now
	ctx := context.Background()

	if ok, _ := s.Acquire(ctx, "a"); !ok {
		t.Fatal("acquire a")
	}
	clock.Advance(400 * time.Millisecond) // > slotTTL：a 不再续期，槽位逻辑过期
	if ok, err := s.Acquire(ctx, "b"); err != nil || !ok {
		t.Errorf("expired slot must be recycled without auto renew, ok=%v err=%v", ok, err)
	}
}

// TestSemaphore_AutoRenew_StopsOnRelease 验收判据②：Release 后 watchdog 必须停止。
//
// 确定性替代（原实现：取命令计数基线后 Sleep(150ms) 等值断言）：先等首个
// 续期 tick 真正发生（watchdog 确实在转），Release 时取得状态指针，随后
// 等待 [lockState.drained]——关闭即 watchdog goroutine 已退出且在途续期
// 命令已返回。此后命令计数不可能增长；至多容忍「基线之后 1 条在途续期 +
// 脚本 EVALSHA→EVAL 回退」的 2 条命令。
func TestSemaphore_AutoRenew_StopsOnRelease(t *testing.T) {
	s, mr := newAutoRenewSemaphore(t, "sem:ar-stop", 1, time.Minute, 20*time.Millisecond, 0, nil)
	ctx := context.Background()

	if ok, err := s.Acquire(ctx, "a"); err != nil || !ok {
		t.Fatalf("acquire a: ok=%v err=%v", ok, err)
	}
	st := watchdogState(t, &s.sessions, "a")
	base := mr.CommandCount()
	waitCommandCountAbove(t, mr, base) // 等首个续期 tick 真的发生

	if err := s.Release(ctx, "a"); err != nil {
		t.Fatalf("release a: %v", err)
	}
	before := mr.CommandCount()
	waitDrained(t, st)
	after := mr.CommandCount()
	if after < before || after > before+2 {
		t.Errorf("watchdog still renewing after Release: commands %d -> %d (#126: must stop)", before, after)
	}
	if _, ok := s.sessions.Load("a"); ok {
		t.Error("watchdog state must be removed after Release")
	}
}

// TestSemaphore_AutoRenew_SlotLostAlertAndExit 验收判据③：Renew 返回
// (false, nil)（槽位被外部回收，模拟配额被接管）时，watchdog 必须上报告警
// 并退出——「以为自己还占着配额」是静默脑裂形态。告警经注入 logger 捕获
// （notify channel 同步）；退出经 drained 关闭钉住（goroutine 退出且在途
// 续期已返回），不再用固定观察窗的命令计数等值断言。
func TestSemaphore_AutoRenew_SlotLostAlertAndExit(t *testing.T) {
	s, _ := newAutoRenewSemaphore(t, "sem:ar-lost", 1, time.Minute, 30*time.Millisecond, 0, newCaptureLogger())
	ctx := context.Background()

	if ok, err := s.Acquire(ctx, "a"); err != nil || !ok {
		t.Fatalf("acquire a: ok=%v err=%v", ok, err)
	}
	st := watchdogState(t, &s.sessions, "a")
	lg := s.log.(*captureLogger)

	// 外部回收槽位（绕过 Release：模拟运维清理/配额被接管）。
	if err := s.client.Del(ctx, s.key).Err(); err != nil {
		t.Fatalf("del zset: %v", err)
	}
	waitWarn(t, lg)
	if n := lg.countByMsg("auto renew failed: semaphore slot lost or recycled"); n == 0 {
		t.Fatalf("slot-lost alert missing, events: %+v", lg.events)
	}

	// watchdog 必须已退出：drained 关闭 = 不再发起任何续期命令。
	waitDrained(t, st)
	if _, ok := s.sessions.Load("a"); ok {
		t.Error("watchdog state must be cleaned when the watchdog exits after slot loss (#257)")
	}
}

// TestSemaphore_AutoRenew_MaxLifetimeSafetyNet 安全网：忘记 Release 时，续期
// 到 maxAutoRenew 上限即放弃（告警可观测），槽位 slotTTL 后自然过期回收。
//
// 告警经 logger channel 同步（真实 maxLifetime 计时器仍走墙钟，不 sleep）；
// 「槽位已回收」用注入时钟把逻辑时间推过最后续期的 score 过期点即可，
// 不再 Sleep(900ms) 等真实 TTL。
func TestSemaphore_AutoRenew_MaxLifetimeSafetyNet(t *testing.T) {
	const slotTTL = 2 * time.Second
	s, _ := newAutoRenewSemaphore(t, "sem:ar-max", 1, slotTTL, 30*time.Millisecond, 250*time.Millisecond, newCaptureLogger())
	clock := newFakeClock(time.Now())
	s.now = clock.Now
	ctx := context.Background()

	if ok, err := s.Acquire(ctx, "a"); err != nil || !ok {
		t.Fatalf("acquire a: ok=%v err=%v", ok, err)
	}
	st := watchdogState(t, &s.sessions, "a")
	lg := s.log.(*captureLogger)

	waitWarn(t, lg)
	if n := lg.countByMsg("auto renew exceeded max lifetime, giving up slot"); n == 0 {
		t.Fatalf("max-lifetime alert missing, events: %+v", lg.events)
	}
	waitDrained(t, st) // 放弃续期后 goroutine 已退出

	// 逻辑时间越过最后续期写下的过期点：槽位可被回收，b 能进。
	clock.Advance(slotTTL + 100*time.Millisecond)
	if ok, err := s.Acquire(ctx, "b"); err != nil || !ok {
		t.Fatalf("slot must be recyclable after max auto-renew lifetime, ok=%v err=%v", ok, err)
	}
	// b 会启动新的 watchdog：显式释放并等它退出，避免跨用例泄漏。
	stB := watchdogState(t, &s.sessions, "b")
	if err := s.Release(ctx, "b"); err != nil {
		t.Fatalf("release b: %v", err)
	}
	waitDrained(t, stB)
}

// TestSemaphore_AutoRenew_UnlimitedKeepsSlot 负值 = 不限制（兼容旧行为）：
// 逻辑时间越过默认安全网（10×slotTTL）后，槽位仍被续期保活。
//
// 确定性替代（原实现 Sleep(1300ms) 越过墙钟安全网点）：注入时钟把逻辑
// 时间推进 12×slotTTL，每一步等 watchdog 刷新 score 后再推进——auto renew
// 未停止、槽位仍在未来。负值 ⇒ 无 deadline 的口径同时由
// pkgdistlock.MaxLifetime 断言（安全网计时器根本不会创建，无需真等 1s）。
func TestSemaphore_AutoRenew_UnlimitedKeepsSlot(t *testing.T) {
	const (
		slotTTL = 1 * time.Second
		key     = "sem:ar-unlim"
	)
	s, mr := newAutoRenewSemaphore(t, key, 1, slotTTL, 10*time.Millisecond, -1, nil)
	if got := pkgdistlock.MaxLifetime(s.maxAutoRenew, s.slotTTL); got != 0 {
		t.Fatalf("negative max auto renew must mean no deadline, MaxLifetime = %v", got)
	}
	clock := newFakeClock(time.Now())
	s.now = clock.Now
	ctx := context.Background()

	if ok, _ := s.Acquire(ctx, "a"); !ok {
		t.Fatal("acquire a")
	}
	// 逻辑时间推进 12×slotTTL（= 默认安全网 10×slotTTL 的 1.2 倍）；
	// 步长 500ms ≤ slotTTL/2，墙钟停顿容忍度扩大到 1s。
	for i := 0; i < 24; i++ {
		clock.Advance(500 * time.Millisecond)
		waitSlotScore(t, mr, key, "a", clock.Now().Add(slotTTL).UnixMilli())
	}
	if ok, _ := s.Acquire(ctx, "b"); ok {
		t.Error("unlimited auto renew must keep the slot past the default safety-net point")
	}

	st := watchdogState(t, &s.sessions, "a")
	if err := s.Release(ctx, "a"); err != nil {
		t.Fatalf("release a: %v", err)
	}
	waitDrained(t, st)
}

// TestSemaphore_AutoRenew_ReacquireNoOrphan 同一 identifier 幂等重 Acquire：
// 旧 watchdog 被安全停掉（Swap），Release 一次后两个状态都不再续期——不存在
// 孤儿续期 goroutine 在已释放槽位上打转（#33 同族，防误导性告警）。
//
// 确定性替代（原实现两个 Sleep 观察窗）：等旧 watchdog 首个 tick 真正发生
// 后重 Acquire；Release 后分别等旧/新状态的 drained 关闭（goroutine 退出），
// 命令计数至多允许各 1 条在途续期。
func TestSemaphore_AutoRenew_ReacquireNoOrphan(t *testing.T) {
	s, mr := newAutoRenewSemaphore(t, "sem:ar-orphan", 2, time.Minute, 20*time.Millisecond, 0, nil)
	ctx := context.Background()

	if ok, _ := s.Acquire(ctx, "a"); !ok {
		t.Fatal("acquire a (1st)")
	}
	stFirst := watchdogState(t, &s.sessions, "a")
	base := mr.CommandCount()
	waitCommandCountAbove(t, mr, base) // 首个 watchdog 至少续期一次

	if ok, _ := s.Acquire(ctx, "a"); !ok { // 幂等刷新 + watchdog 重启
		t.Fatal("re-acquire a must be idempotent")
	}
	stSecond := watchdogState(t, &s.sessions, "a")
	if stSecond == stFirst {
		t.Fatal("re-acquire must install a new watchdog state (old one stopped via Swap)")
	}
	if err := s.Release(ctx, "a"); err != nil {
		t.Fatalf("release a: %v", err)
	}
	before := mr.CommandCount()
	waitDrained(t, stSecond)
	waitDrained(t, stFirst)
	after := mr.CommandCount()
	if after < before || after > before+2 {
		t.Errorf("orphan watchdog still renewing after Release: commands %d -> %d", before, after)
	}
}

// TestSemaphore_AutoRenew_Options 选项注入语义：interval 非正值忽略（保留
// slotTTL/2 推导）、maxAutoRenew 三档取值原样保留、nil logger 保留缺省。
func TestSemaphore_AutoRenew_Options(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })

	s := NewSemaphore(c, "k", 1, time.Second,
		WithSemaphoreAutoRenew(),
		WithSemaphoreRenewInterval(-1), // 非正忽略
		WithSemaphoreMaxAutoRenew(30*time.Second),
		WithSemaphoreLogger(nil),
	)
	if !s.autoRenew {
		t.Error("WithSemaphoreAutoRenew must enable autoRenew")
	}
	if s.renewInterval != 0 {
		t.Errorf("non-positive renew interval must be ignored, got %v", s.renewInterval)
	}
	if s.maxAutoRenew != 30*time.Second {
		t.Errorf("maxAutoRenew = %v, want 30s", s.maxAutoRenew)
	}
	if s.log == nil {
		t.Error("nil logger must keep the default (non-nil) instance logger")
	}

	unlimited := NewSemaphore(c, "k", 1, time.Second, WithSemaphoreMaxAutoRenew(-1))
	if unlimited.maxAutoRenew >= 0 {
		t.Errorf("negative maxAutoRenew must be preserved (unlimited), got %v", unlimited.maxAutoRenew)
	}
}

// --- #257：槽位丢失/放弃续期回调与状态表清理 ---

// TestSemaphore_AutoRenew_OnSlotLostCallbackAndStateCleanup 端到端回归
// #257：外部回收槽位后，WithSemaphoreOnLockLost 必须收到 identifier，
// 且 sessions 条目在 watchdog 退出时被 CompareAndDelete 清掉。
func TestSemaphore_AutoRenew_OnSlotLostCallbackAndStateCleanup(t *testing.T) {
	lost := make(chan string, 1)
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	s := NewSemaphore(c, "sem:ar-lost-cb", 1, time.Minute,
		WithSemaphoreAutoRenew(),
		WithSemaphoreRenewInterval(10*time.Millisecond),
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
	if err := s.client.Del(ctx, s.key).Err(); err != nil {
		t.Fatalf("del zset: %v", err)
	}

	select {
	case id := <-lost:
		if id != "a" {
			t.Fatalf("WithSemaphoreOnLockLost must receive the identifier, got %q", id)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("WithSemaphoreOnLockLost must fire when renew reports slot loss")
	}

	waitDrained(t, st)
	if _, ok := s.sessions.Load("a"); ok {
		t.Fatal("s.sessions entry must be cleaned when watchdog exits after slot loss (#257)")
	}
}

// TestSemaphore_AutoRenew_OnSlotLostCallback_GaveUp 端到端回归 #257：达到
// WithSemaphoreMaxAutoRenew 上限放弃续期时同样触发回调并清理 sessions。
func TestSemaphore_AutoRenew_OnSlotLostCallback_GaveUp(t *testing.T) {
	gaveUp := make(chan string, 1)
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	s := NewSemaphore(c, "sem:ar-gaveup-cb", 1, time.Minute,
		WithSemaphoreAutoRenew(),
		WithSemaphoreRenewInterval(10*time.Millisecond),
		WithSemaphoreMaxAutoRenew(60*time.Millisecond),
		WithSemaphoreOnLockLost(func(id string) {
			select {
			case gaveUp <- id:
			default:
			}
		}),
	)
	ctx := context.Background()

	if ok, err := s.Acquire(ctx, "a"); err != nil || !ok {
		t.Fatalf("Acquire: ok=%v err=%v", ok, err)
	}
	st := watchdogState(t, &s.sessions, "a")

	select {
	case id := <-gaveUp:
		if id != "a" {
			t.Fatalf("WithSemaphoreOnLockLost must receive the identifier on gave-up, got %q", id)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("WithSemaphoreOnLockLost must fire when max auto-renew lifetime is reached")
	}

	waitDrained(t, st)
	if _, ok := s.sessions.Load("a"); ok {
		t.Fatal("s.sessions entry must be cleaned when watchdog exits after max lifetime (#257)")
	}
}
