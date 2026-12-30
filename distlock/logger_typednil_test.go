package distlock

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// mustNotPanic 断言 fn 不 panic（typed-nil logger 触发路径的受控验收）。
func mustNotPanic(t *testing.T, name string, fn func()) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("[%s] 不得 panic，got %v", name, r)
		}
	}()
	fn()
}

// TestWithLogger_TypedNilKeepsDefault #442：「传 nil 保留缺省」守卫必须覆盖
// typed-nil——此前裸 log != nil 放行 typed-nil logx.Logger 实现并安装为实例
// logger，logr() 原样返回它，watchdog 告警在 typed-nil 上 nil 解引用 panic。
func TestWithLogger_TypedNilKeepsDefault(t *testing.T) {
	defaultCap := swapDefault(t)
	var typedNil *captureLogger
	l := NewRedisLocker(nil, WithLogger(typedNil))

	mustNotPanic(t, "RedisLocker.logr().Warn", func() {
		l.logr().Warn("typed-nil logger probe")
	})
	const msg = "typed-nil logger probe"
	if got := defaultCap.countByMsg(msg); got != 1 {
		t.Fatalf("WithLogger(typed-nil) 必须保留缺省 logger（告警落 logx.Default），got %d, want 1", got)
	}

	// 零值实例（未经构造器）兜底同口径：log 为 typed-nil 时 logr() 仍回包级缺省。
	var zero RedisLocker
	zero.log = typedNil
	mustNotPanic(t, "zero-value RedisLocker.logr().Warn", func() {
		zero.logr().Warn("zero-value typed-nil probe")
	})
	if got := defaultCap.countByMsg("zero-value typed-nil probe"); got != 1 {
		t.Fatalf("零值实例的 typed-nil log 必须兜底回包级缺省 logger，got %d, want 1", got)
	}
}

// TestWithSemaphoreLogger_TypedNilKeepsDefault #442：WithSemaphoreLogger 与
// Semaphore.logr() 的同款守卫（此前裸 lg != nil / s.log != nil 放行 typed-nil）。
func TestWithSemaphoreLogger_TypedNilKeepsDefault(t *testing.T) {
	defaultCap := swapDefault(t)
	var typedNil *captureLogger
	s := NewSemaphore(nil, "sem:typed-nil-direct", 1, time.Minute, WithSemaphoreLogger(typedNil))

	mustNotPanic(t, "Semaphore.logr().Warn", func() {
		s.logr().Warn("sem typed-nil direct probe")
	})
	if got := defaultCap.countByMsg("sem typed-nil direct probe"); got != 1 {
		t.Fatalf("WithSemaphoreLogger(typed-nil) 必须保留缺省 logger（告警落 logx.Default），got %d, want 1", got)
	}
}

// TestSemaphore_Release_TypedNilLoggerKeepsDefault #442 形态 1：owner hash
// 缺失告警路径（Release 调用方 goroutine 同步）在 typed-nil logger 被安装后
// nil 解引用 panic；守卫修复后 Release 保持幂等 nil，Warn 落缺省 logger。
func TestSemaphore_Release_TypedNilLoggerKeepsDefault(t *testing.T) {
	mr := miniredis.RunT(t)
	defaultCap := swapDefault(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })

	var typedNil *captureLogger
	s := NewSemaphore(c, "sem:typed-nil-release", 1, time.Minute, WithSemaphoreLogger(typedNil))
	ctx := context.Background()
	if ok, err := s.Acquire(ctx, "a"); err != nil || !ok {
		t.Fatalf("Acquire: ok=%v err=%v", ok, err)
	}
	if !mr.Del(semaphoreOwnerKey(s.key)) {
		t.Fatal("premise broken: owner hash must exist before deletion")
	}

	var relErr error
	mustNotPanic(t, "Semaphore.Release", func() { relErr = s.Release(ctx, "a") })
	if relErr != nil {
		t.Fatalf("Release with missing owner hash must stay idempotent nil, got %v", relErr)
	}
	const msg = "semaphore release: owner hash 缺失，token 无法校验，槽由 slotTTL 回收"
	if got := defaultCap.countByMsg(msg); got != 1 {
		t.Fatalf("owner hash 缺失告警必须落缺省 logger，got %d, want 1", got)
	}
}

// TestRedisLocker_TypedNilLoggerWatchdogStillWarns #442 形态 2：续期 watchdog
// 的告警在 async.GoSafe 收编的 goroutine 内执行——typed-nil logger 被安装后
// panic 被 recover，goroutine 静默死亡（续期停止且无告警）；守卫修复后安全网
// 到期告警仍落缺省 logger，watchdog 正常收尾。
func TestRedisLocker_TypedNilLoggerWatchdogStillWarns(t *testing.T) {
	mr := miniredis.RunT(t)
	defaultCap := swapDefault(t)
	var typedNil *captureLogger
	l := newShortLifetimeLocker(t, mr.Addr(), typedNil)

	ctx := context.Background()
	if _, err := l.TryLock(ctx, "lk", time.Second); err != nil {
		t.Fatalf("TryLock: %v", err)
	}
	waitWarn(t, defaultCap)
	const msg = "auto renew exceeded max lifetime, giving up lock"
	if got := defaultCap.countByMsg(msg); got != 1 {
		t.Fatalf("typed-nil WithLogger 下 watchdog 告警必须落缺省 logger，got %d, want 1", got)
	}
	waitForNoAutoRenewGoroutines(t)
}
