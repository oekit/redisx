package distlock

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/oekit/pkg/besteffort"
	pkgdistlock "github.com/oekit/pkg/distlock"
	"github.com/redis/go-redis/v9"
)

// --- #257a：Unlock/Release 与调用方 ctx 取消状态解耦 ---
//
// 口径对齐 pkg/distlock.ReleaseUncancelable：调用方 ctx 已取消时仍必须把
// 解锁命令发出去。修复前 go-redis 在发包前返回 context.Canceled，DEL/ZREM
// 不执行、watchdog 不停——`defer cancel(); defer lock.Unlock(ctx)` 的常见
// 写法下锁孤儿到 TTL 过期（ttl=30s 时 watchdog 会续期到 10×ttl）。
//
// --- redisx#296：释放上界退役裸 WithTimeout，改弃子限时（besteffort） ---
//
// #296 基准裁决：go-redis 默认（ContextTimeoutEnabled=false）下 caller
// deadline 打不断在途 socket 读——裸 WithTimeout 的限时是虚构的；CTE=true
// 时内层 deadline 则恰在弃子到点把「后台继续」的释放命令取消、孤儿锁窗口
// 回归。Unlock 的内层 WithTimeout 已退役（上界在外层 pkg 释放纪律），本层
// ctx 只剥取消不下发 deadline；Semaphore.Release 就地改弃子限时
// besteffort.Do，到点返回 besteffort.ErrTimeout、命令后台继续至自然完成。
// 旧 hangScriptHook（阻塞在 <-ctx.Done() 上）恰让虚构上界「生效」，属
// #296 定性的 mock 伪证，由本文件的 gatedScriptHook（无视 ctx 的真实挂死）
// 取代。

// TestLocker_UnlockWithCanceledCtxReleases 回归 #257：已取消 ctx 调 Unlock
// 必须成功删锁（nil），且锁 key 真正从 Redis 消失。
func TestLocker_UnlockWithCanceledCtxReleases(t *testing.T) {
	l, mr := newTestLocker(t)
	ctx := context.Background()

	ownerID, err := l.TryLock(ctx, "canceled-unlock", time.Minute)
	if err != nil {
		t.Fatalf("TryLock: %v", err)
	}
	if !mr.Exists("lock:canceled-unlock") {
		t.Fatal("expected lock key to exist before Unlock")
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel() // 模拟 defer cancel() 先于 defer Unlock 执行

	if err := l.Unlock(canceled, "canceled-unlock", ownerID); err != nil {
		t.Fatalf("Unlock with canceled ctx must still release the lock (#257): %v", err)
	}
	if mr.Exists("lock:canceled-unlock") {
		t.Fatal("lock key must be deleted despite canceled caller context (#257)")
	}
}

// TestSemaphore_ReleaseWithCanceledCtxFreesSlot 回归 #257：已取消 ctx 调
// Release 必须成功释放槽位，后续 Acquire 能拿到配额。
func TestSemaphore_ReleaseWithCanceledCtxFreesSlot(t *testing.T) {
	s, _, _ := newTestSemaphore(t, "sem:canceled-release", 1, time.Minute)
	ctx := context.Background()

	if ok, err := s.Acquire(ctx, "a"); err != nil || !ok {
		t.Fatalf("Acquire: ok=%v err=%v", ok, err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()

	if err := s.Release(canceled, "a"); err != nil {
		t.Fatalf("Release with canceled ctx must still free the slot (#257): %v", err)
	}
	if ok, err := s.Acquire(ctx, "b"); err != nil || !ok {
		t.Fatalf("slot must be free after Release with canceled ctx, ok=%v err=%v", ok, err)
	}
}

// gatedScriptHook 在 EVAL/EVALSHA 调用点采样 ctx 状态，随后模拟真实 socket
// 层挂死：gate 非 nil 时阻塞在 gate 上、**无视 ctx**（redisx#296：caller
// deadline/取消打不断在途 socket 读；取代旧 hangScriptHook——它阻塞在
// <-ctx.Done() 上，恰让虚构的 WithTimeout 上界「生效」，属 mock 伪证）。
// close(gate) 放行后命令照常执行；done 在命令完成后关闭——弃子「后台继续」
// 语义的确定性同步点。gate 为 nil 时是纯采样 pass-through。
type gatedScriptHook struct {
	gate chan struct{}
	done chan struct{}
	once sync.Once

	mu         sync.Mutex
	calls      int
	noDeadline bool // 调用点 ctx 无 deadline（#296：释放层不下发限时）
	noCancel   bool // 调用点 ctx 未取消（#257：WithoutCancel 纪律）
}

// newGatedScriptHook 返回挂死模式：eval 调用阻塞至 close(hook.gate)。
func newGatedScriptHook() *gatedScriptHook {
	return &gatedScriptHook{gate: make(chan struct{}), done: make(chan struct{})}
}

// newRecordingScriptHook 返回纯采样 pass-through 模式（不阻塞）。
func newRecordingScriptHook() *gatedScriptHook {
	return &gatedScriptHook{}
}

func (h *gatedScriptHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *gatedScriptHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() != "eval" && cmd.Name() != "evalsha" {
			return next(ctx, cmd)
		}
		h.mu.Lock()
		_, hasDeadline := ctx.Deadline()
		h.calls++
		h.noDeadline = !hasDeadline
		h.noCancel = ctx.Err() == nil
		h.mu.Unlock()
		if h.gate != nil {
			<-h.gate // 真实 socket 挂死模拟：ctx 的取消/deadline 与放行无关
		}
		err := next(ctx, cmd)
		if h.done != nil {
			h.once.Do(func() { close(h.done) })
		}
		return err
	}
}

func (h *gatedScriptHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// state 返回调用点采样快照（calls / 无 deadline / 未取消）。
func (h *gatedScriptHook) state() (calls int, noDeadline bool, noCancel bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.calls, h.noDeadline, h.noCancel
}

// TestLocker_ReleaseBoundedWhenBackendHangs 回归 #257+redisx#296：释放动作
// 必须有**真实**墙钟上界，且到点弃子后释放命令继续在后台完成。
//
// 旧形态（已废）：Unlock 内层 WithTimeout(WithoutCancel, releaseTimeout)，
// 钩子阻塞在 <-ctx.Done() 上恰让虚构上界「生效」（#296：mock 伪证——真实
// socket 层不受 caller deadline 影响），并断言 context.DeadlineExceeded。
// 新契约：墙钟上界在外层释放纪律 pkg/distlock.ReleaseUncancelable 的
// besteffort 弃子——到点返回 besteffort.ErrTimeout（与 pkg 侧
// TestReleaseUncancelable_Bounded 同一口径），放行后 DEL 仍完成（后台继续
// 语义，withlock.go ReleaseUncancelable 的承诺）。pkg 包内 releaseTimeout
// 对 redisx 测试不可注入（固定 3s），故墙钟以宽上界断言「按时返回」。
func TestLocker_ReleaseBoundedWhenBackendHangs(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	l := NewRedisLocker(c)

	ownerID, err := l.TryLock(context.Background(), "hang-unlock", time.Minute)
	if err != nil {
		t.Fatalf("TryLock: %v", err)
	}
	// 预载解锁脚本：EVALSHA 一次命中，钩子恰好观测一次释放调用。
	if err := unlockScript.Load(context.Background(), c).Err(); err != nil {
		t.Fatalf("preload unlock script: %v", err)
	}

	hook := newGatedScriptHook()
	c.AddHook(hook)

	start := time.Now()
	err = pkgdistlock.ReleaseUncancelable(context.Background(), l, "hang-unlock", ownerID)
	elapsed := time.Since(start)

	if !errors.Is(err, besteffort.ErrTimeout) {
		t.Fatalf("挂起后端下释放应以 besteffort.ErrTimeout 收场（不再 DeadlineExceeded）, got %v", err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("到点不得以 context.DeadlineExceeded 收场（redisx#296：内层 WithTimeout 已退役）")
	}
	if elapsed > 10*time.Second {
		t.Fatalf("释放耗时 %v：弃子墙钟上界未生效（应 ~pkg releaseTimeout 3s）", elapsed)
	}

	// 弃子后台继续：到点返回后 DEL 仍要跑完——放行挂死的 socket，锁必须
	// 真正消失（孤儿锁窗口不得回归）。
	close(hook.gate)
	select {
	case <-hook.done:
	case <-time.After(2 * time.Second):
		t.Fatal("弃子后 DEL 未在后台继续完成")
	}
	if mr.Exists("lock:hang-unlock") {
		t.Fatal("弃子到点返回后，后台 DEL 必须仍完成删锁")
	}

	calls, noDeadline, noCancel := hook.state()
	if calls != 1 {
		t.Fatalf("释放脚本调用次数 = %d, want 1", calls)
	}
	if !noDeadline {
		t.Fatal("释放调用点 ctx 携带了 deadline——弃子纪律要求 Redis 层无 deadline（redisx#296）")
	}
	if !noCancel {
		t.Fatal("释放调用点 ctx 已取消——WithoutCancel 纪律失效（#257）")
	}
}

// TestLocker_UnlockNoDeadlineAtRedisLayer 钉住 redisx#296 的层内契约：
// Unlock 不再往 Redis 层下发任何 deadline（内层 WithTimeout 已退役）——
// caller ctx 自带的 deadline 同样被 WithoutCancel 剥离，释放命令的完成
// 上界只由底层（socket ReadTimeout）承担，CTE 配置两态下语义一致。与
// TestLocker_UnlockWithCanceledCtxReleases 合起来钉住「取消不传播、
// deadline 不下发」两侧。
func TestLocker_UnlockNoDeadlineAtRedisLayer(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	l := NewRedisLocker(c)

	ownerID, err := l.TryLock(context.Background(), "no-deadline-unlock", time.Minute)
	if err != nil {
		t.Fatalf("TryLock: %v", err)
	}
	if err := unlockScript.Load(context.Background(), c).Err(); err != nil {
		t.Fatalf("preload unlock script: %v", err)
	}

	hook := newRecordingScriptHook()
	c.AddHook(hook)

	// caller ctx 自带 deadline——不得下传 Redis 层（弃子/WithoutCancel 纪律）。
	callerCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	if err := l.Unlock(callerCtx, "no-deadline-unlock", ownerID); err != nil {
		t.Fatalf("Unlock: %v", err)
	}
	if mr.Exists("lock:no-deadline-unlock") {
		t.Fatal("lock key must be deleted")
	}

	calls, noDeadline, noCancel := hook.state()
	if calls != 1 {
		t.Fatalf("释放脚本调用次数 = %d, want 1", calls)
	}
	if !noDeadline {
		t.Fatal("Unlock 调用点 ctx 携带了 deadline——内层 WithTimeout 应已退役（redisx#296）")
	}
	if !noCancel {
		t.Fatal("Unlock 调用点 ctx 已取消——WithoutCancel 纪律失效（#257）")
	}
}

// TestSemaphore_ReleaseBoundedWhenBackendHangs 回归 #257+redisx#296（与
// TestLocker_ReleaseBoundedWhenBackendHangs 同形态；墙钟上界走本包
// releaseTimeout 注入，可在 50ms 收敛）：挂死后端下 Release 以
// besteffort.ErrTimeout 收场，到点弃子后 ZREM 后台继续完成、槽位真正释放。
func TestSemaphore_ReleaseBoundedWhenBackendHangs(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	s := NewSemaphore(c, "sem:hang-release", 1, time.Minute)

	if ok, err := s.Acquire(context.Background(), "a"); err != nil || !ok {
		t.Fatalf("Acquire: ok=%v err=%v", ok, err)
	}
	if err := semaphoreReleaseScript.Load(context.Background(), c).Err(); err != nil {
		t.Fatalf("preload release script: %v", err)
	}

	hook := newGatedScriptHook()
	c.AddHook(hook) // Acquire 已完成，后续 EVAL 即释放 ZREM

	old := releaseTimeout
	releaseTimeout = 50 * time.Millisecond
	t.Cleanup(func() { releaseTimeout = old })

	start := time.Now()
	err := s.Release(context.Background(), "a")
	elapsed := time.Since(start)

	if !errors.Is(err, besteffort.ErrTimeout) {
		t.Fatalf("挂死后端下 Release 应以 besteffort.ErrTimeout 收场, got %v", err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("到点不得以 context.DeadlineExceeded 收场（redisx#296：内层 WithTimeout 已退役）")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("Release 必须受弃子墙钟上界约束, took %v", elapsed)
	}

	// 弃子后台继续：到点返回后 ZREM 仍要跑完，槽位真正让出。
	close(hook.gate)
	select {
	case <-hook.done:
	case <-time.After(2 * time.Second):
		t.Fatal("弃子后 ZREM 未在后台继续完成")
	}
	calls, noDeadline, noCancel := hook.state()
	if calls != 1 {
		t.Fatalf("释放脚本调用次数 = %d, want 1", calls)
	}
	if !noDeadline {
		t.Fatal("释放调用点 ctx 携带了 deadline——弃子纪律要求 Redis 层无 deadline（redisx#296）")
	}
	if !noCancel {
		t.Fatal("释放调用点 ctx 已取消——WithoutCancel 纪律失效（#257）")
	}
	if ok, err := s.Acquire(context.Background(), "b"); err != nil || !ok {
		t.Fatalf("slot must be freed after background ZREM completes, ok=%v err=%v", ok, err)
	}
}

// TestWithOnLockLost_Set 选项注入的纯构造测试（不依赖 Redis）。
func TestWithOnLockLost_Set(t *testing.T) {
	called := false
	l := NewRedisLocker(nil, WithOnLockLost(func(key string) { called = true }))
	if l.onLockLost == nil {
		t.Fatal("expected onLockLost to be set")
	}
	l.onLockLost("k")
	if !called {
		t.Error("expected callback called")
	}
}

// TestWithSemaphoreOnLockLost_Set 选项注入的纯构造测试（不依赖 Redis）。
func TestWithSemaphoreOnLockLost_Set(t *testing.T) {
	var got string
	s := NewSemaphore(nil, "sem:opt", 1, time.Minute, WithSemaphoreOnLockLost(func(id string) { got = id }))
	if s.onSlotLost == nil {
		t.Fatal("expected onSlotLost to be set")
	}
	s.onSlotLost("a")
	if got != "a" {
		t.Errorf("expected identifier forwarded, got %q", got)
	}
}
