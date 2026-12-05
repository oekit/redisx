package distlock

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/oekit/pkg/besteffort"
	"github.com/redis/go-redis/v9"
)

// --- P1-3：Semaphore 会话纪元（token 绑定）的确定性交错回归 ---
//
// 修复前：释放脚本只按 member=identifier 做 ZREM，无 token 校验；Release
// 先 ZREM、watchdog 后停；stopAutoRenew(identifier) 无条件 LoadAndDelete。
// 两个可观测的静默破坏：
//
//	交错一：A 的 Release ZREM 弃子后台继续 → B 用同一 identifier 重新
//	        Acquire 成功 → A 迟到的 ZREM 删掉 B 的槽（配额被凭空多占）；
//	交错二：A Release 的 ZREM 完成 → B 重新 Acquire 并换入新 watchdog →
//	        A 的 stopAutoRenew 按 identifier 停掉 B 的 watchdog → B 仍以为
//	        占着配额，slotTTL 后槽静默过期、配额超限。
//
// 两个用例都用 channel 控制 Release 的卡点（脚本执行前/执行后各一种），
// 不靠 sleep 凑竞态；白盒断言 owner hash / sessions 状态表。

// releaseScriptGateHook 按 release 脚本 SHA 命中一次，在脚本执行前
// （post=false，模拟「ZREM 挂住/被弃子后仍在后台」）或执行后（post=true，
// 模拟「ZREM 已完成、尚未走到 stopAutoRenew」）用 channel 卡住。只卡第一
// 次命中：Acquire/后续 Release 走各自脚本或 once 已消耗，不受影响。
type releaseScriptGateHook struct {
	sha     string
	post    bool
	gate    chan struct{}
	entered chan struct{}
	done    chan struct{}
	once    sync.Once
}

func newReleaseScriptGateHook(post bool) *releaseScriptGateHook {
	return &releaseScriptGateHook{
		sha:     semaphoreReleaseScript.Hash(),
		post:    post,
		gate:    make(chan struct{}),
		entered: make(chan struct{}),
		done:    make(chan struct{}),
	}
}

func (h *releaseScriptGateHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *releaseScriptGateHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() != "evalsha" {
			return next(ctx, cmd)
		}
		args := cmd.Args()
		if len(args) < 2 || args[1] != h.sha {
			return next(ctx, cmd)
		}
		gated := false
		h.once.Do(func() { gated = true })
		if !gated {
			return next(ctx, cmd)
		}
		if h.post {
			err := next(ctx, cmd)
			close(h.entered)
			<-h.gate
			close(h.done)
			return err
		}
		close(h.entered)
		<-h.gate
		err := next(ctx, cmd)
		close(h.done)
		return err
	}
}

func (h *releaseScriptGateHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// acquireScriptGateHook 按 acquire 脚本 SHA 命中，在**脚本执行之后**（Redis
// 已写入本代 token）、返回调用方之前用 channel 卡住第一次 Acquire；同时
// 记录并通知「第二次 acquire 脚本真正发起」——用于把「Redis 定序」与「进程
// 调度序」构造为相反（P1-2 确定性交错）。acquire 脚本须预先 Load，保证
// 全部命中走 EVALSHA（args[1] 即 SHA）。
type acquireScriptGateHook struct {
	sha     string
	gate    chan struct{}
	entered chan struct{} // 第一次脚本已执行、卡在 gate 上
	second  chan struct{} // 第二次 acquire 脚本已发起（旧实现下会先完成）

	mu       sync.Mutex
	seen     int
	secondOn sync.Once
}

func newAcquireScriptGateHook() *acquireScriptGateHook {
	return &acquireScriptGateHook{
		sha:     semaphoreAcquireScript.Hash(),
		gate:    make(chan struct{}),
		entered: make(chan struct{}),
		second:  make(chan struct{}),
	}
}

func (h *acquireScriptGateHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *acquireScriptGateHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() != "evalsha" {
			return next(ctx, cmd)
		}
		args := cmd.Args()
		if len(args) < 2 || args[1] != h.sha {
			return next(ctx, cmd)
		}
		h.mu.Lock()
		h.seen++
		n := h.seen
		h.mu.Unlock()
		if n == 1 {
			err := next(ctx, cmd) // Redis 先写入第一代 token
			close(h.entered)
			<-h.gate // 卡住第一代的 beginSession
			return err
		}
		h.secondOn.Do(func() { close(h.second) })
		return next(ctx, cmd)
	}
}

func (h *acquireScriptGateHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// waitSignal 是 channel 同步点（超时只是防死锁护栏，不参与竞态判定）。
func waitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatalf("timeout waiting for %s", what)
	}
}

// TestSemaphoreOwnerKey_SharesClusterSlot 钉住旁路 hash 键与主 ZSET 键的
// Redis Cluster 同 slot 构造（多键 Lua 脚本的硬前提）：含 hash-tag 的 key
// 直接追加后缀；无 tag 的 key 包成 "{key}:owner"。
func TestSemaphoreOwnerKey_SharesClusterSlot(t *testing.T) {
	cases := []string{
		"quota:git-sync",
		"plain",
		"{app}:quota",
		"quota:{git-sync}",
	}
	for _, key := range cases {
		owner := semaphoreOwnerKey(key)
		if got, want := clusterSlot(owner), clusterSlot(key); got != want {
			t.Fatalf("owner key %q slot=%d differs from zset key %q slot=%d (cluster CROSSSLOT)", owner, got, key, want)
		}
	}

	// 键名形态钉：无 tag 键必须包出完整 key 作为 tag。
	if got := semaphoreOwnerKey("quota:git-sync"); got != "{quota:git-sync}:owner" {
		t.Fatalf("owner key shape changed: got %q, want %q", got, "{quota:git-sync}:owner")
	}
}

// TestSemaphore_Release_AbandonedZREMDoesNotDeleteNewSession 交错一（P1-3）：
// A 的 Release 被弃子后，ZREM 仍在后台挂着；B 用同一 identifier 重新
// Acquire 成功（新 token）；随后 A 的迟到 ZREM 落地，必须因 token 不匹配
// 而不删 B 的槽。
func TestSemaphore_Release_AbandonedZREMDoesNotDeleteNewSession(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	s := NewSemaphore(c, "sem:p13-late-zrem", 1, time.Minute)
	ctx := context.Background()
	ownerKey := semaphoreOwnerKey(s.key)

	if ok, err := s.Acquire(ctx, "a"); err != nil || !ok {
		t.Fatalf("Acquire a: ok=%v err=%v", ok, err)
	}
	tokenA, ok := s.loadSessionToken("a")
	if !ok || tokenA == "" {
		t.Fatal("acquire must register a session token")
	}
	// 预载释放脚本：Release 侧只会有一次 EVALSHA，hook 卡点即真实 ZREM。
	if err := semaphoreReleaseScript.Load(ctx, c).Err(); err != nil {
		t.Fatalf("preload release script: %v", err)
	}

	hook := newReleaseScriptGateHook(false)
	c.AddHook(hook)

	old := releaseTimeout
	releaseTimeout = 50 * time.Millisecond
	t.Cleanup(func() { releaseTimeout = old })

	// A 的 Release 到点返回 ErrTimeout；ZREM 仍卡在 hook 里（后台弃子继续）。
	start := time.Now()
	err := s.Release(ctx, "a")
	if !errors.Is(err, besteffort.ErrTimeout) {
		t.Fatalf("Release must be bounded by releaseTimeout while ZREM hangs, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("Release wall clock unbounded: %v", elapsed)
	}
	waitSignal(t, hook.entered, "release script to reach the gate")

	// B 用同一 identifier 重新 Acquire：ZSCORE 命中 → 幂等刷新成功并换入
	// 新 token（修复前这正是被 A 迟到 ZREM 误删的「新会话槽」）。
	if got, aerr := s.Acquire(ctx, "a"); aerr != nil || !got {
		t.Fatalf("re-Acquire a as new session: ok=%v err=%v", got, aerr)
	}
	tokenB, ok := s.loadSessionToken("a")
	if !ok || tokenB == "" || tokenB == tokenA {
		t.Fatalf("re-Acquire must install a fresh session token (A=%q B=%q)", tokenA, tokenB)
	}

	// 放行 A 的迟到 ZREM，等它真正落地。
	close(hook.gate)
	waitSignal(t, hook.done, "abandoned release ZREM to complete")

	// 槽必须仍属于 B：member 保留、score 未过期、owner token 仍是 B。
	members, err := mr.ZMembers(s.key)
	if err != nil {
		t.Fatalf("ZMembers: %v", err)
	}
	if len(members) != 1 || members[0] != "a" {
		t.Fatalf("late ZREM from old session deleted the new session slot: members=%v", members)
	}
	if got := mr.HGet(ownerKey, "a"); got != tokenB {
		t.Fatalf("owner token must still be B's session: got %q want %q", got, tokenB)
	}
	if _, err := mr.ZScore(s.key, "a"); err != nil {
		t.Fatalf("slot score must survive the late ZREM: %v", err)
	}

	// 收尾：B 的会话可正常释放，证明槽确实还归 B 所有。
	if err := s.Release(ctx, "a"); err != nil {
		t.Fatalf("release B session: %v", err)
	}
	if members, _ := mr.ZMembers(s.key); len(members) != 0 {
		t.Fatalf("B release must free the slot, members=%v", members)
	}
}

// TestSemaphore_Release_LateStopDoesNotKillNewWatchdog 交错二（P1-3）：
// A Release 的 ZREM 已完成（槽已删除），但 stopAutoRenew 尚未执行；B 用
// 同一 identifier 重新 Acquire 并换入新 watchdog；A 迟到的 stopAutoRenew
// 只允许停自己的那代状态——B 的 watchdog 必须仍在运行，否则 B 会在
// slotTTL 后静默丢槽。
func TestSemaphore_Release_LateStopDoesNotKillNewWatchdog(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	// renewInterval=1h：观察窗口内 watchdog 不发生续期 tick，断言只针对
	// 「状态是否被停」，不受续期命令数干扰。
	s := NewSemaphore(c, "sem:p13-late-stop", 1, time.Minute,
		WithSemaphoreAutoRenew(),
		WithSemaphoreRenewInterval(time.Hour),
	)
	ctx := context.Background()
	ownerKey := semaphoreOwnerKey(s.key)

	if ok, err := s.Acquire(ctx, "a"); err != nil || !ok {
		t.Fatalf("Acquire a: ok=%v err=%v", ok, err)
	}
	tokenA, ok := s.loadSessionToken("a")
	if !ok || tokenA == "" {
		t.Fatal("acquire must register a session token")
	}
	if err := semaphoreReleaseScript.Load(ctx, c).Err(); err != nil {
		t.Fatalf("preload release script: %v", err)
	}

	hook := newReleaseScriptGateHook(true) // 卡在脚本执行之后
	c.AddHook(hook)

	relErr := make(chan error, 1)
	go func() { relErr <- s.Release(ctx, "a") }()
	waitSignal(t, hook.entered, "release ZREM to finish before stopAutoRenew")
	// 前提校验：A 的 ZREM 确已落地（槽已释放），而不是 EVALSHA NOSCRIPT 后
	// 尚未重试——否则本用例测不到 stopAutoRenew 的时序窗口。
	if members, _ := mr.ZMembers(s.key); len(members) != 0 {
		t.Fatalf("premise broken: release ZREM did not execute, members=%v", members)
	}

	// B 重新 Acquire 同一 identifier：新 token + 新 watchdog（Swap 停旧）。
	if got, err := s.Acquire(ctx, "a"); err != nil || !got {
		t.Fatalf("re-Acquire a as new session: ok=%v err=%v", got, err)
	}
	tokenB, ok := s.loadSessionToken("a")
	if !ok || tokenB == "" || tokenB == tokenA {
		t.Fatalf("re-Acquire must install a fresh session token (A=%q B=%q)", tokenA, tokenB)
	}
	vB, ok := s.sessions.Load("a")
	if !ok {
		t.Fatal("new session must install its watchdog state")
	}
	stateB := vB.(*lockState)
	if stateB.ownerID != tokenB {
		t.Fatalf("watchdog state must be bound to the new session token: got %q want %q", stateB.ownerID, tokenB)
	}

	// 放行 A 的 Release：它现在才走到 endSession/stopAutoRenew。
	close(hook.gate)
	select {
	case err := <-relErr:
		if err != nil {
			t.Fatalf("release A: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("release A did not return after gate release")
	}

	// 交错二核心断言：B 的 watchdog 状态原样在位、未被 stop（stopChan 未关）。
	cur, ok := s.sessions.Load("a")
	if !ok {
		t.Fatal("old session's Release removed the new session watchdog state")
	}
	if cur.(*lockState) != stateB {
		t.Fatal("new session watchdog state was replaced by old session's Release")
	}
	select {
	case <-stateB.stopChan:
		t.Fatal("old session's stopAutoRenew killed the new session watchdog (P1-3 interleaving 2)")
	default:
	}
	// 槽也必须仍归 B（A 的 Release 不允许碰新会话槽）。
	if members, _ := mr.ZMembers(s.key); len(members) != 1 || members[0] != "a" {
		t.Fatalf("new session slot must survive old session's Release, members=%v", members)
	}
	if got := mr.HGet(ownerKey, "a"); got != tokenB {
		t.Fatalf("owner token must still be B's session: got %q want %q", got, tokenB)
	}

	// 收尾：B 的 Release 必须能正常停掉自己的 watchdog。
	if err := s.Release(ctx, "a"); err != nil {
		t.Fatalf("release B session: %v", err)
	}
	select {
	case <-stateB.stopChan:
	case <-time.After(time.Second):
		t.Fatal("B's own Release must stop its watchdog")
	}
}

// TestSemaphore_Release_NoLocalSessionIsNoop 钉住 0.17.0 的会话作用域：
// Release 只释放本实例 Acquire 建立的会话；无本实例会话时幂等返回 nil 且
// 不触碰 Redis——凭 identifier 跨实例代释放会重新引入「误删新会话」，不再
// 支持。另一个实例的槽必须原样保留。
func TestSemaphore_Release_NoLocalSessionIsNoop(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })
	ctx := context.Background()

	holder := NewSemaphore(c, "sem:p13-noop", 1, time.Minute)
	other := NewSemaphore(c, "sem:p13-noop", 1, time.Minute)

	if ok, err := holder.Acquire(ctx, "a"); err != nil || !ok {
		t.Fatalf("Acquire a: ok=%v err=%v", ok, err)
	}
	if err := other.Release(ctx, "a"); err != nil {
		t.Fatalf("release without a local session must be idempotent nil, got %v", err)
	}
	if members, _ := mr.ZMembers(holder.key); len(members) != 1 || members[0] != "a" {
		t.Fatalf("release from an instance without the session must not delete the slot, members=%v", members)
	}
	if err := holder.Release(ctx, "a"); err != nil {
		t.Fatalf("holder release: %v", err)
	}
}

// TestSemaphore_Acquire_SameIdentifierConcurrentKeepsSessionInSync 回归 P1-2：
// 同一 identifier 的两次并发 Acquire，让「Redis 定序」与「进程调度序」相反
// ——第一次脚本已在 Redis 写入 t1 后卡住，第二次完整跑完（Redis 写入 t2、
// 本地登记 t2），随后放行第一次（本地登记 t1）。
//
// 修复前：本地 token=t1、Redis owner=t2，t1 的 watchdog 首次续期即失败 →
// 误触发 onSlotLost、endSession 清掉唯一 token，槽无人续期直到 slotTTL。
// 修复后：条带锁把「脚本 + beginSession」串行化，第二次在第一次登记完成
// 后才执行，最终本地 token 与 Redis HGET 一致，且 onSlotLost 不触发。
func TestSemaphore_Acquire_SameIdentifierConcurrentKeepsSessionInSync(t *testing.T) {
	mr := miniredis.RunT(t)
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })

	lost := make(chan string, 4)
	s := NewSemaphore(c, "sem:p12-concurrent", 1, time.Second,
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
	ownerKey := semaphoreOwnerKey(s.key)

	// 预载 acquire 脚本：后续全部走 EVALSHA，hook 才能按 SHA 稳定命中。
	if err := semaphoreAcquireScript.Load(ctx, c).Err(); err != nil {
		t.Fatalf("preload acquire script: %v", err)
	}
	hook := newAcquireScriptGateHook()
	c.AddHook(hook)

	type acquireResult struct {
		ok  bool
		err error
	}
	results := make(chan acquireResult, 2)
	first := func() {
		ok, err := s.Acquire(ctx, "a")
		results <- acquireResult{ok: ok, err: err}
	}
	second := func() {
		ok, err := s.Acquire(ctx, "a")
		results <- acquireResult{ok: ok, err: err}
	}

	go first()
	waitSignal(t, hook.entered, "first acquire script to reach the post-execution gate")
	go second()
	// 旧实现下第二次脚本会在 gate 放行前完成；新实现下它被条带锁挡在
	// Acquire 入口。两者都等待固定窗口后放行，断言只依赖最终一致性。
	select {
	case <-hook.second:
	case <-time.After(100 * time.Millisecond):
	}
	close(hook.gate)

	for i := 0; i < 2; i++ {
		select {
		case r := <-results:
			if r.err != nil || !r.ok {
				t.Fatalf("concurrent Acquire #%d: ok=%v err=%v", i+1, r.ok, r.err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("concurrent Acquire #%d did not return", i+1)
		}
	}

	// 核心断言：本地会话 token 必须与 Redis owner 字段一致（同一代），
	// 且槽仍是该 identifier 的。
	token, ok := s.loadSessionToken("a")
	if !ok || token == "" {
		t.Fatal("concurrent Acquire must leave a local session token")
	}
	if got := mr.HGet(ownerKey, "a"); got != token {
		t.Fatalf("local token diverged from Redis owner (P1-2): local=%q redis=%q", token, got)
	}
	if members, err := mr.ZMembers(s.key); err != nil || len(members) != 1 || members[0] != "a" {
		t.Fatalf("slot must be held by identifier a, members=%v err=%v", members, err)
	}

	// 本地 watchdog 与 Redis 同代，续期必须成功：观察窗口覆盖多个 tick
	// （10ms），onSlotLost 不得被误触发。
	select {
	case id := <-lost:
		t.Fatalf("onSlotLost fired spuriously for a consistent session (P1-2): %q", id)
	case <-time.After(150 * time.Millisecond):
	}
	if got := mr.HGet(ownerKey, "a"); got != token {
		t.Fatalf("Redis owner changed during watchdog window: got %q want %q", got, token)
	}

	// 收尾：释放并等待 watchdog 停止。
	if err := s.Release(ctx, "a"); err != nil {
		t.Fatalf("release: %v", err)
	}
}
