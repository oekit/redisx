package distlock

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

// --- P2-6：过期槽分块清理的批量写（unpack）回归 ---
//
// 修复前脚本对每个过期成员执行 2 次 redis.call（单条 ZREM + 单条 HDEL），
// 1e6 成员 ≈ 数百万次调用，直接长时间阻塞 Redis。修复后每轮 256 个成员只
// 发 1 次 ZRANGEBYSCORE + 2 次批量写（3 call/轮）。用例造 >300 个过期成员
// （跨 2 个以上批次）验证：全部物理清除、owner hash 无残留、清理计数正确。

// seedExpiredSlots 直接向 ZSET/owner hash 写入 n 个已过期成员（score 早于
// 注入时钟的 now），模拟崩溃持有者堆积。
func seedExpiredSlots(t *testing.T, s *Semaphore, mr *miniredis.Miniredis, ownerKey string, now time.Time, n int) {
	t.Helper()
	score := float64(now.Add(-time.Minute).UnixMilli())
	for i := 0; i < n; i++ {
		member := fmt.Sprintf("expired-%04d", i)
		if _, err := mr.ZAdd(s.key, score, member); err != nil {
			t.Fatalf("seed ZAdd %q: %v", member, err)
		}
		mr.HSet(ownerKey, member, "stale-token")
	}
}

// TestSemaphore_Cleanup_BatchDeletesExpiredMembers Cleanup 跨多批清理 700 个
// 过期成员：返回值等于成员数（>300），ZSET 与 owner hash 全空。
func TestSemaphore_Cleanup_BatchDeletesExpiredMembers(t *testing.T) {
	s, mr, clock := newTestSemaphore(t, "sem:batch-cleanup", 1, time.Minute)
	ownerKey := semaphoreOwnerKey(s.key)
	const expired = 700
	seedExpiredSlots(t, s, mr, ownerKey, (*clock)[0], expired)

	n, err := s.Cleanup(context.Background(), 0)
	if err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if n <= 300 || n != expired {
		t.Fatalf("Cleanup must batch-delete all %d expired members, got %d", expired, n)
	}
	// 成员全部删除后 Redis 会回收空 ZSET/空 hash：两键都应不存在（空容器
	// 不残留也是「全清」的一部分）。
	if mr.Exists(s.key) {
		t.Fatalf("expired ZSET %q must be gone after cleanup, keys=%v", s.key, mr.Keys())
	}
	if mr.Exists(ownerKey) {
		t.Fatalf("empty owner hash %q must be gone after cleanup, keys=%v", ownerKey, mr.Keys())
	}
}

// TestSemaphore_Acquire_BatchDeletesExpiredMembers Acquire 的原子清理路径
// 同样跨多批删除 400 个过期成员，随后正常占槽：最终 ZSET/owner hash 只剩
// 新持有者一条。
func TestSemaphore_Acquire_BatchDeletesExpiredMembers(t *testing.T) {
	s, mr, clock := newTestSemaphore(t, "sem:batch-acquire", 1, time.Minute)
	ownerKey := semaphoreOwnerKey(s.key)
	const expired = 400
	seedExpiredSlots(t, s, mr, ownerKey, (*clock)[0], expired)

	ok, err := s.Acquire(context.Background(), "live")
	if err != nil || !ok {
		t.Fatalf("Acquire after batch cleanup: ok=%v err=%v", ok, err)
	}
	members, err := mr.ZMembers(s.key)
	if err != nil {
		t.Fatalf("ZMembers: %v", err)
	}
	if len(members) != 1 || members[0] != "live" {
		t.Fatalf("only the live holder must remain in ZSET, got %v", members)
	}
	if fields, err := mr.HKeys(ownerKey); err != nil {
		t.Fatalf("HKeys: %v", err)
	} else if len(fields) != 1 || fields[0] != "live" {
		t.Fatalf("owner hash must contain only the live holder, got %v", fields)
	}
}
