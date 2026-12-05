package distlock

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// --- v0.19.0：WithRetryJitter（Lock 重试间隔抖动） ---
//
// 实际等待 = interval×(1 + ratio×(2u-1))，u∈[0,1) 均匀随机（±ratio）。
// ratio=0（默认/未设置）= 无抖动（不调用随机源），行为与 v0.18 一致；
// 超范围（<0、>=1、NaN/Inf）构造期 panic。

// TestWithRetryJitter_DefaultAndExplicit 默认关闭抖动，显式设置写入字段；
// 构造器自带非 nil 的默认随机源。
func TestWithRetryJitter_DefaultAndExplicit(t *testing.T) {
	def := NewRedisLocker(nil)
	if def.retryJitter != 0 {
		t.Fatalf("default retryJitter = %v, want 0 (no jitter)", def.retryJitter)
	}
	if def.jitter == nil {
		t.Fatal("default jitter source must be non-nil (math/rand.Float64)")
	}

	l := NewRedisLocker(nil, WithRetryJitter(0.35))
	if l.retryJitter != 0.35 {
		t.Fatalf("retryJitter = %v, want 0.35", l.retryJitter)
	}
}

// TestWithRetryJitter_BoundaryValid 合法边界：0（关闭）与尽可能接近 1 的
// 值都不得 panic。
func TestWithRetryJitter_BoundaryValid(t *testing.T) {
	for _, ratio := range []float64{0, math.SmallestNonzeroFloat64, 0.5, math.Nextafter(1, 0)} {
		l := NewRedisLocker(nil, WithRetryJitter(ratio))
		if l.retryJitter != ratio {
			t.Fatalf("retryJitter = %v, want %v", l.retryJitter, ratio)
		}
	}
}

// TestWithRetryJitter_OutOfRangePanics 超范围在构造期 panic（选项族无 error
// 返回值，非法 ratio 没有安全缺省可回落，属于编程错误）；文案点名选项与
// 合法区间。
func TestWithRetryJitter_OutOfRangePanics(t *testing.T) {
	cases := []struct {
		name  string
		ratio float64
	}{
		{"negative-small", -0.01},
		{"negative", -1},
		{"one", 1},
		{"above-one", 1.5},
		{"nan", math.NaN()},
		{"positive-inf", math.Inf(1)},
		{"negative-inf", math.Inf(-1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatalf("WithRetryJitter(%v) must panic", tc.ratio)
				}
				msg := fmt.Sprint(r)
				for _, want := range []string{"WithRetryJitter", "[0,1)"} {
					if !strings.Contains(msg, want) {
						t.Fatalf("panic message must contain %q, got %q", want, msg)
					}
				}
			}()
			_ = NewRedisLocker(nil, WithRetryJitter(tc.ratio))
		})
	}
}

// TestRetryDelay_RatioZeroIgnoresJitterSource ratio=0 直接返回 interval：
// 注入的随机源一次都不能被调用（默认路径的时间形态与 v0.18 一致）。
func TestRetryDelay_RatioZeroIgnoresJitterSource(t *testing.T) {
	l := NewRedisLocker(nil, WithRetryInterval(250*time.Millisecond))
	called := 0
	l.jitter = func() float64 {
		called++
		return 1
	}
	if got := l.retryDelay(); got != 250*time.Millisecond {
		t.Fatalf("retryDelay() = %v, want interval 250ms", got)
	}
	if called != 0 {
		t.Fatalf("ratio=0 must not consult the jitter source, called %d times", called)
	}

	// 零值实例：retryInterval=0 兜底默认 100ms，不 panic。
	zero := &RedisLocker{}
	if got := zero.retryDelay(); got != defaultRetryInterval {
		t.Fatalf("zero-value retryDelay() = %v, want default %v", got, defaultRetryInterval)
	}
}

// TestRetryDelay_JitterFormula 钉住公式：interval=100ms、ratio=0.5 时
// u=0→50ms、u=0.25→75ms、u=0.5→100ms、u=1→150ms。
func TestRetryDelay_JitterFormula(t *testing.T) {
	l := NewRedisLocker(nil, WithRetryInterval(100*time.Millisecond), WithRetryJitter(0.5))
	cases := []struct {
		u    float64
		want time.Duration
	}{
		{0, 50 * time.Millisecond},
		{0.25, 75 * time.Millisecond},
		{0.5, 100 * time.Millisecond},
		{1, 150 * time.Millisecond},
	}
	for _, tc := range cases {
		l.jitter = func() float64 { return tc.u }
		if got := l.retryDelay(); got != tc.want {
			t.Fatalf("retryDelay(u=%v) = %v, want %v", tc.u, got, tc.want)
		}
	}
}

// TestRetryDelay_DefaultJitterWithinBounds 默认随机源（math/rand）下等待
// 恒落在 interval×(1±ratio)：100ms、ratio=0.25 ⇒ [75ms,125ms]。
func TestRetryDelay_DefaultJitterWithinBounds(t *testing.T) {
	l := NewRedisLocker(nil, WithRetryInterval(100*time.Millisecond), WithRetryJitter(0.25))
	for i := 0; i < 1000; i++ {
		d := l.retryDelay()
		if d < 75*time.Millisecond || d > 125*time.Millisecond {
			t.Fatalf("iteration %d: retryDelay() = %v, want within [75ms,125ms]", i, d)
		}
	}
}

// TestRetryWait_CappedByRemainingTimeout 单次等待按 timeout 剩余时间截断：
// 抖动放大到 150ms 时，剩余 40ms ⇒ 只睡 40ms；剩余充足 ⇒ 150ms；剩余
// 非正 ⇒ 0（调用方先封口）。
func TestRetryWait_CappedByRemainingTimeout(t *testing.T) {
	l := NewRedisLocker(nil, WithRetryInterval(100*time.Millisecond), WithRetryJitter(0.5))
	l.jitter = func() float64 { return 1 } // 上限 150ms

	if got := l.retryDelay(); got != 150*time.Millisecond {
		t.Fatalf("premise: retryDelay() = %v, want 150ms", got)
	}
	cases := []struct {
		remaining time.Duration
		want      time.Duration
	}{
		{40 * time.Millisecond, 40 * time.Millisecond},
		{time.Second, 150 * time.Millisecond},
		{0, 0},
		{-time.Second, 0},
	}
	for _, tc := range cases {
		if got := l.retryWait(tc.remaining); got != tc.want {
			t.Fatalf("retryWait(%v) = %v, want %v", tc.remaining, got, tc.want)
		}
	}
}

// TestLock_JitterWaitCappedByRemainingTimeout 集成验收：抖动上限 1.9×400ms
// 时，timeout=60ms 的 Lock 必须在剩余时间内醒来并返回 ErrLockTimeout，
// 不能睡过 deadline（否则返回时间被抖动放大到数百 ms）。
func TestLock_JitterWaitCappedByRemainingTimeout(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	ctx := context.Background()

	other := NewRedisLocker(c)
	ownerID, err := other.TryLock(ctx, "jitter-held", time.Minute)
	if err != nil {
		t.Fatalf("seed TryLock: %v", err)
	}
	defer func() { _ = other.Unlock(ctx, "jitter-held", ownerID) }()

	l := NewRedisLocker(c,
		WithRetryInterval(400*time.Millisecond),
		WithRetryJitter(0.9),
	)
	l.jitter = func() float64 { return math.Nextafter(1, 0) } // 上限 ≈760ms

	start := time.Now()
	got, err := l.Lock(ctx, "jitter-held", time.Minute, 60*time.Millisecond)
	elapsed := time.Since(start)

	if !errors.Is(err, ErrLockTimeout) {
		t.Fatalf("Lock = (%q, %v), want ErrLockTimeout", got, err)
	}
	if got != "" {
		t.Fatalf("timeout path must return empty ownerID, got %q", got)
	}
	if elapsed > 250*time.Millisecond {
		t.Fatalf("jittered wait must be capped by remaining timeout (~60ms), elapsed=%v (uncapped would be ~760ms)", elapsed)
	}
}

// TestLock_WithJitter_SucceedsAfterContention 抖动路径仍能正常抢到锁：
// 他方释放后按抖动等待重试并成功（不改变 Lock 的获取语义）。
func TestLock_WithJitter_SucceedsAfterContention(t *testing.T) {
	l, _ := newTestLocker(t)
	ctx := context.Background()

	firstOwner, err := l.TryLock(ctx, "jitter-contend", time.Minute)
	if err != nil {
		t.Fatalf("seed TryLock: %v", err)
	}
	contended := make(chan struct{}, 1)
	l.onLock = func(_ string, acquired bool, err error) {
		if !acquired && err == nil {
			select {
			case contended <- struct{}{}:
			default:
			}
		}
	}
	l.retryInterval = 5 * time.Millisecond
	l.retryJitter = 0.5
	l.jitter = func() float64 { return 0 } // 下限 2.5ms
	go func() {
		<-contended
		_ = l.Unlock(context.Background(), "jitter-contend", firstOwner)
	}()

	ownerID, err := l.Lock(ctx, "jitter-contend", time.Minute, 2*time.Second)
	if err != nil {
		t.Fatalf("Lock with jitter must succeed after contention, got %v", err)
	}
	if ownerID == firstOwner {
		t.Fatalf("expected new ownerID, got the released one %q", ownerID)
	}
	if err := l.Unlock(ctx, "jitter-contend", ownerID); err != nil {
		t.Fatalf("cleanup Unlock: %v", err)
	}
}
