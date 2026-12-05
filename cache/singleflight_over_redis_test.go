package cache

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cachepkg "github.com/oekit/pkg/cache"
)

// TestSingleFlightCache_ConcurrentMissSharesSource 钉住 v0.18.0 审计
// （P2-7 裁决）的组合契约：RedisCache **不内建** singleflight，需要折叠
// 并发回源时用 pkg/cache.NewSingleFlightCache 装饰——本用例证明该装饰下
// N 个并发 miss 只触发 1 次 Source，且共享同一结果。
//
// 确定性：Source 阻塞在 release 上；N 个 goroutine 全部进入 GetOrLoad（inside==N）
// 后先断言 calls==1（若 singleflight 失效，N 个 miss 会各自调 Source，
// calls 立即变 N），再放行。不依赖 sleep 时序。
func TestSingleFlightCache_ConcurrentMissSharesSource(t *testing.T) {
	client, _ := newTestRedisClient(t)
	var calls, inside atomic.Int32
	entered := make(chan struct{}, 1)
	release := make(chan struct{})

	inner := NewRedisCache[testUser](client, RedisConfig[testUser]{
		Prefix: "sf:",
		TTL:    time.Minute,
		Source: func(_ context.Context, key string) (*testUser, error) {
			if calls.Add(1) == 1 {
				entered <- struct{}{}
			}
			<-release // 首个回源卡住，保证其余调用必须走 singleflight 汇合
			return &testUser{ID: 42, Name: key}, nil
		},
	})
	sf := cachepkg.NewSingleFlightCache(inner)
	ctx := context.Background()

	const n = 16
	var wg sync.WaitGroup
	results := make([]*testUser, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			inside.Add(1)
			results[i], errs[i] = sf.GetOrLoad(ctx, "hot")
			inside.Add(-1)
		}(i)
	}

	// 等首个 Source 真正进入。
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first Source call did not start")
	}

	// 等全部 goroutine 进入 Get。它们要么已汇合到 singleflight 等待，要么
	// 已命中回填后的缓存；两种情形都不应再产生新的 Source 调用。
	deadline := time.Now().Add(2 * time.Second)
	for inside.Load() < int32(n) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if inside.Load() < int32(n) {
		t.Fatalf("only %d/%d goroutines entered GetOrLoad before timeout", inside.Load(), n)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("Source called %d times under singleflight (want 1): 并发回源未被折叠", got)
	}

	close(release)
	wg.Wait()

	if got := calls.Load(); got != 1 {
		t.Fatalf("Source calls after completion = %d, want 1", got)
	}
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("goroutine %d: err=%v", i, errs[i])
		}
		if results[i] == nil || results[i].ID != 42 || results[i].Name != "hot" {
			t.Fatalf("goroutine %d: unexpected result %+v", i, results[i])
		}
	}
}
