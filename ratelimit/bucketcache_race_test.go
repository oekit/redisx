package ratelimit

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestBucketCache_NoStaleBucketAcrossClear（bucketcache 清扫竞态回归）：
// 「建桶」与「回切清扫」并发交错时，朴素实现存在窗口——建桶方条目落库在
// clear 扫描之后，旧降级周期的桶穿越清扫存活，下一故障窗口直接命中陈旧桶。
// epoch 化后：clear 完成后缓存里不会有早于本次清扫的条目，下一降级周期
// 必须重新调工厂建新桶（每代数一次的工厂契约）。
//
// 确定性交错用工厂闸门构造：get 的工厂阻塞期间执行 clear（清扫扫描发生在
// 条目落库之后、工厂返回之前），工厂放行后 get 校验点必须自摘本条目。
func TestBucketCache_NoStaleBucketAcrossClear(t *testing.T) {
	var calls atomic.Int32
	release := make(chan struct{})
	c := &bucketCache{build: func(key string) LocalLimiter {
		calls.Add(1)
		<-release // 工厂挂起：制造「已落库、未返回」的竞态交错点
		return newTestLocalLimiter()
	}}

	done := make(chan LocalLimiter, 1)
	go func() { done <- c.get("k") }()
	// 等工厂已被调用（条目已落库、once 已进入工厂体）
	for calls.Load() == 0 {
		time.Sleep(time.Millisecond)
	}

	c.clear() // 恢复观测：清扫扫描跑在建桶返回之前（最恶劣交错）

	close(release)
	if lim := <-done; lim == nil {
		t.Fatal("建桶方应拿到工厂产物（once 语义不变）")
	}

	// 下一降级周期：必须重新调工厂拿新桶，而不是命中穿越清扫的陈旧桶。
	if lim := c.get("k"); lim == nil {
		t.Fatal("第二周期应重建桶")
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("清扫竞态：陈旧桶穿越 clear 存活（工厂调用 %d 次，want 2）——修后每故障窗口一个干净桶周期", got)
	}
}

// TestBucketCache_ClearRemovesBuiltEntries：清扫语义主干不受 epoch 化影响
// ——已建成的条目在 clear 后不再命中（#167 高基数清理）。
func TestBucketCache_ClearRemovesBuiltEntries(t *testing.T) {
	var calls atomic.Int32
	c := &bucketCache{build: func(key string) LocalLimiter {
		calls.Add(1)
		return newTestLocalLimiter()
	}}
	if lim := c.get("k"); lim == nil {
		t.Fatal("首次 get 应建桶")
	}
	c.clear()
	_ = c.get("k")
	if got := calls.Load(); got != 2 {
		t.Fatalf("clear 后应重建（工厂调用 %d 次，want 2）", got)
	}
}

// TestBucketCache_NilBuildNotCached：工厂返回 nil 的「无桶」结论不缓存，
// 下次降级再调工厂（按 key 动态提供/收回语义，epoch 化后 winner 路径同样保持）。
func TestBucketCache_NilBuildNotCached(t *testing.T) {
	var calls atomic.Int32
	c := &bucketCache{build: func(key string) LocalLimiter {
		calls.Add(1)
		return nil
	}}
	for i := 0; i < 3; i++ {
		if lim := c.get("k"); lim != nil {
			t.Fatalf("第 %d 次 get 应返回 nil（工厂返回 nil）", i+1)
		}
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("nil 不缓存：工厂应每次重调（%d 次，want 3）", got)
	}
}

// TestBucketCache_ConcurrentClearAndGet 压一轮并发交错，-race 下不变量不破：
// clear 之后落在缓存里的条目必然是当前代（无陈旧桶穿越）。
func TestBucketCache_ConcurrentClearAndGet(t *testing.T) {
	c := &bucketCache{build: func(key string) LocalLimiter { return newTestLocalLimiter() }}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() { defer wg.Done(); _ = c.get("k") }()
		go func() { defer wg.Done(); c.clear() }()
	}
	wg.Wait()
	// 终态：再 clear 一次后 get 必然是全新代（工厂闭包无计数，仅跑 -race 探竞态）
	c.clear()
	_ = c.get("k")
}

// newTestLocalLimiter 构造一个最小可用 LocalLimiter（借用同包测试既有形态）。
func newTestLocalLimiter() LocalLimiter {
	return newLocalBucket(10, 10)
}
