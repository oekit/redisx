package distlock

import (
	"context"
	"testing"
	"time"
)

// --- P2-7：owner hash 生存期与删除语义 ---
//
// owner hash 是 ZSET 槽的旁路索引（identifier → 会话 token），不是配额真相
// 的载体。修复前它没有 TTL：全体持有者死亡后 ZSET 槽由 score 过期回收，
// owner 字段却只在 Cleanup/Acquire 按成员 HDEL 时才消失——高基数 identifier
// 下无界增长。现在 acquire/renew 成功都会 PEXPIRE（max(2×slotTTL, 1min)），
// 活跃持有者随操作续命，全员死亡后自行过期。
//
// 若 hash 被逐出/外部删除，Release 无法校验 token：返回 nil（幂等不变）但
// 记 Warn，槽交给 slotTTL 回收——绝不盲删同 identifier 可能的新会话。

// TestSemaphore_OwnerHashTTL_AcquireAndRenewRefresh 钉住 owner hash 的 TTL：
// acquire 后 PTTL 为正且等于 max(2×slotTTL, 1min)；renew 成功后从临近过期
// 回填到完整生存期。
func TestSemaphore_OwnerHashTTL_AcquireAndRenewRefresh(t *testing.T) {
	s, mr, _ := newTestSemaphore(t, "sem:owner-ttl", 1, time.Minute)
	ctx := context.Background()
	ownerKey := semaphoreOwnerKey(s.key)

	if ok, err := s.Acquire(ctx, "a"); err != nil || !ok {
		t.Fatalf("Acquire: ok=%v err=%v", ok, err)
	}
	want := 2 * time.Minute // max(2×1min, 1min)
	if got := mr.TTL(ownerKey); got != want {
		t.Fatalf("owner hash TTL after acquire = %v, want %v", got, want)
	}

	// 模拟接近过期（hash 比槽先到点），renew 必须把它刷新回完整生存期。
	mr.SetTTL(ownerKey, 5*time.Second)
	if ok, err := s.Renew(ctx, "a"); err != nil || !ok {
		t.Fatalf("Renew: ok=%v err=%v", ok, err)
	}
	if got := mr.TTL(ownerKey); got != want {
		t.Fatalf("owner hash TTL after renew = %v, want refreshed to %v", got, want)
	}

	// 极短 slotTTL 时下限 1min：hash 不得先于槽过期而失去 token 校验能力。
	short, shortMR, _ := newTestSemaphore(t, "sem:owner-ttl-short", 1, 10*time.Second)
	if ok, err := short.Acquire(ctx, "a"); err != nil || !ok {
		t.Fatalf("Acquire (short slotTTL): ok=%v err=%v", ok, err)
	}
	if got := shortMR.TTL(semaphoreOwnerKey(short.key)); got != time.Minute {
		t.Fatalf("owner hash TTL for short slotTTL = %v, want 1min floor", got)
	}
}

// TestSemaphore_Release_MissingOwnerHashWarnsButIsIdempotent 回归 P2-7：
// owner hash 被外部删除后 Release 返回 nil（幂等不变），只记 Warn；槽不在
// 本地盲删（交给 slotTTL 回收），本地会话 token 正常清理。
func TestSemaphore_Release_MissingOwnerHashWarnsButIsIdempotent(t *testing.T) {
	lg := newCaptureLogger()
	s, mr, _ := newTestSemaphore(t, "sem:owner-missing", 1, time.Minute)
	s.log = lg
	ctx := context.Background()
	ownerKey := semaphoreOwnerKey(s.key)

	if ok, err := s.Acquire(ctx, "a"); err != nil || !ok {
		t.Fatalf("Acquire: ok=%v err=%v", ok, err)
	}
	// 外部删除 owner hash（模拟逐出/人工清理/整体 TTL 到期）。
	if !mr.Del(ownerKey) {
		t.Fatal("premise broken: owner hash must exist before deletion")
	}

	if err := s.Release(ctx, "a"); err != nil {
		t.Fatalf("Release with missing owner hash must stay idempotent nil, got %v", err)
	}
	const msg = "semaphore release: owner hash 缺失，token 无法校验，槽由 slotTTL 回收"
	if got := lg.countByMsg(msg); got != 1 {
		t.Fatalf("missing owner hash must emit exactly one Warn %q, got %d: %+v", msg, got, lg.events)
	}
	// 不盲删：ZSET 槽仍在，由 slotTTL 到期回收（同 identifier 可能有新会话，
	// 无 token 校验的删除会误伤）。
	if members, err := mr.ZMembers(s.key); err != nil || len(members) != 1 || members[0] != "a" {
		t.Fatalf("release must not blindly delete the slot without token verification, members=%v err=%v", members, err)
	}
	// 本地会话 token 仍要清掉：本代会话到此结束，后续 Renew 不得再发命令。
	if _, ok := s.loadSessionToken("a"); ok {
		t.Fatal("local session token must be cleared even when owner hash is missing")
	}
}
