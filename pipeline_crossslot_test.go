package redisx

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// --- #342：Pipeline.Del/Exists 多键在分片客户端上的同 slot/同分片立约 ---
//
// 前提（go-redis v9.24.1 语义）：单条多键命令在 Cluster pipeline 中按首键
// slot 路由，跨 slot 由服务端报 CROSSSLOT；Ring 对单条命令按首键的 ring
// 一致性哈希路由（cmdShard），跨分片时其余键被静默漏删/漏探（无错误）。

// TestPipeline_Del_Exists_SingleNodeUnaffected 钉住单节点口径零改动：
// 多键 Del/Exists 照常单命令排队（不做任何校验）、一次往返执行、结果为
// 裸 DEL/EXISTS 语义。
func TestPipeline_Del_Exists_SingleNodeUnaffected(t *testing.T) {
	c, mr := newTestClient(t, "x:")
	ctx := context.Background()
	for _, k := range []string{"a", "b"} {
		if err := c.Set(ctx, k, "v", time.Minute).Err(); err != nil {
			t.Fatal(err)
		}
	}

	p := c.Pipeline()
	del := p.Del(ctx, "a", "b", "gone")
	exists := p.Exists(ctx, "a", "b", "nope")
	// 排队期无拒绝信号
	if del.Err() != nil || exists.Err() != nil {
		t.Fatalf("单节点多键 Del/Exists 不应被校验拒绝: %v / %v", del.Err(), exists.Err())
	}
	if p.Len() != 2 {
		t.Fatalf("两条多键命令都应进入管道，Len = %d", p.Len())
	}
	cmds, err := p.Exec(ctx)
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if len(cmds) != 2 {
		t.Fatalf("Exec cmds = %d, want 2", len(cmds))
	}
	if n, err := del.Result(); err != nil || n != 2 {
		t.Fatalf("Del = %d, %v, want 2（裸 DEL 多键语义）", n, err)
	}
	if n, err := exists.Result(); err != nil || n != 0 {
		t.Fatalf("Exists = %d, %v, want 0（刚被 Del）", n, err)
	}
	for _, k := range []string{"x:a", "x:b"} {
		if mr.Exists(k) {
			t.Fatalf("键 %s 应已删除", k)
		}
	}
}

// newFakeShardedClients 构造不连接的 Cluster 与双分片 miniredis Ring
// （Ring 需真实分片地址做路由实算），分别包成 redisx.Client。
func newFakeShardedClients(t *testing.T) (*Client, *Client, *redis.Ring, *redis.Client, *redis.Client) {
	t.Helper()
	cluster := redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{"127.0.0.1:1"}})
	t.Cleanup(func() { _ = cluster.Close() })

	mr1 := miniredis.RunT(t)
	mr2 := miniredis.RunT(t)
	ring := redis.NewRing(&redis.RingOptions{
		Addrs: map[string]string{"s1": mr1.Addr(), "s2": mr2.Addr()},
	})
	t.Cleanup(func() { _ = ring.Close() })

	// 找一对路由到不同分片的键（Ring 自身路由函数探测）
	var keyA, keyB string
	shards := map[string]*redis.Client{}
	for i := 0; i < 64 && keyB == ""; i++ {
		key := fmt.Sprintf("p342:probe:%d", i)
		shard, err := ring.GetShardClientForKey(key)
		if err != nil {
			t.Fatalf("GetShardClientForKey(%q): %v", key, err)
		}
		shards[key] = shard
		if keyA == "" {
			keyA = key
		} else if shard != shards[keyA] {
			keyB = key
		}
	}
	if keyB == "" {
		t.Fatal("找不到跨分片键对（探测前提破坏）")
	}
	shardA, _ := ring.GetShardClientForKey(keyA)
	shardB, _ := ring.GetShardClientForKey(keyB)

	return NewClientFromClient(cluster), NewClientFromClient(ring), ring, shardA, shardB
}

// TestPipeline_Del_Exists_ClusterContract 回归 #342：Cluster 形态下同 slot
// 多键照常单命令排队；跨 slot 在**排队期**被拒绝——返回 cmd 立即携带
// ErrCrossSlotKeys，命令不进入管道（Len 不含、Exec/ExecChecked 不执行），
// 不再等 Exec 才报 CROSSSLOT。单键不做校验。
func TestPipeline_Del_Exists_ClusterContract(t *testing.T) {
	clusterClient, _, _, _, _ := newFakeShardedClients(t)
	ctx := context.Background()

	// 同 slot（共享非空 hash-tag）多键：照常单命令排队
	p := clusterClient.Pipeline()
	delSame := p.Del(ctx, "{app}:u1", "{app}:u2")
	exSame := p.Exists(ctx, "{app}:u1", "{app}:u2")
	if delSame.Err() != nil || exSame.Err() != nil {
		t.Fatalf("同 slot 多键不得被拒: %v / %v", delSame.Err(), exSame.Err())
	}
	if p.Len() != 2 {
		t.Fatalf("同 slot 多键应进入管道，Len = %d", p.Len())
	}
	// 单键（len<2）不做校验
	if solo := p.Del(ctx, "any-key"); solo.Err() != nil {
		t.Fatalf("单键 Del 不应被校验拒绝: %v", solo.Err())
	}

	// 跨 slot：排队期拒绝（无 dial，验证发生在发命令之前）
	p2 := clusterClient.Pipeline()
	delCross := p2.Del(ctx, "{app}:u1", "{other}:u2")
	if !errors.Is(delCross.Err(), ErrCrossSlotKeys) {
		t.Fatalf("跨 slot Del 应在排队期携带 ErrCrossSlotKeys，got %v", delCross.Err())
	}
	exCross := p2.Exists(ctx, "{app}:u1", "{other}:u2", "{app}:u3")
	if !errors.Is(exCross.Err(), ErrCrossSlotKeys) {
		t.Fatalf("跨 slot Exists 应在排队期携带 ErrCrossSlotKeys，got %v", exCross.Err())
	}
	if p2.Len() != 0 {
		t.Fatalf("被拒命令不得进入管道，Len = %d", p2.Len())
	}
	// 被拒命令不执行：空管道 Exec 无命令、无错误（go-redis v9 口径）
	cmds, err := p2.Exec(ctx)
	if err != nil || len(cmds) != 0 {
		t.Fatalf("被拒命令不应被执行：got cmds=%d err=%v", len(cmds), err)
	}
	// 错误文案应点名操作与键，便于定位
	for _, seed := range []string{"Del", "{app}:u1", "{other}:u2"} {
		if !strings.Contains(delCross.Err().Error(), seed) {
			t.Fatalf("错误文案应含 %q，got %q", seed, delCross.Err())
		}
	}
}

// TestPipeline_Del_Exists_RingContract 回归 #342：Ring 形态下同分片多键
// （共享 hash-tag，Ring 路由同样先取 tag）照常排队并真实执行；跨分片
// 多键在排队期被拒——不再静默只作用于首键分片。
func TestPipeline_Del_Exists_RingContract(t *testing.T) {
	_, ringClient, ring, shardA, shardB := newFakeShardedClients(t)
	ctx := context.Background()
	keyA, keyB := "p342:probe:0", ""

	// 用与 newFakeShardedClients 相同的探测口径重找跨分片键对
	shards := map[string]*redis.Client{keyA: shardA}
	for i := 0; i < 64 && keyB == ""; i++ {
		key := fmt.Sprintf("p342:probe:%d", i)
		shard, err := ring.GetShardClientForKey(key)
		if err != nil {
			t.Fatalf("GetShardClientForKey(%q): %v", key, err)
		}
		shards[key] = shard
		if shard != shardA {
			keyB = key
		}
	}
	if keyB == "" {
		t.Fatal("找不到跨分片键对（探测前提破坏）")
	}
	_ = shardB

	// 跨分片 Del/Exists：排队期拒绝
	p := ringClient.Pipeline()
	delCross := p.Del(ctx, keyA, keyB)
	if !errors.Is(delCross.Err(), ErrCrossSlotKeys) {
		t.Fatalf("跨分片 Del 应排队期携带 ErrCrossSlotKeys，got %v", delCross.Err())
	}
	exCross := p.Exists(ctx, keyA, keyB)
	if !errors.Is(exCross.Err(), ErrCrossSlotKeys) {
		t.Fatalf("跨分片 Exists 应排队期携带 ErrCrossSlotKeys，got %v", exCross.Err())
	}
	if p.Len() != 0 {
		t.Fatalf("被拒命令不得进入管道，Len = %d", p.Len())
	}
	// 单键不做校验
	if solo := p.Del(ctx, keyA); solo.Err() != nil {
		t.Fatalf("单键 Del 不应被校验拒绝: %v", solo.Err())
	}

	// 同分片（共享 hash-tag）多键：放行且真实执行成功（端到端）
	tagged1, tagged2 := "{app}:u1", "{app}:u2"
	shard, err := ring.GetShardClientForKey(tagged1)
	if err != nil {
		t.Fatalf("GetShardClientForKey(%q): %v", tagged1, err)
	}
	if err := shard.Set(ctx, tagged1, "v1", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if err := shard.Set(ctx, tagged2, "v2", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	p2 := ringClient.Pipeline()
	delSame := p2.Del(ctx, tagged1, tagged2)
	if delSame.Err() != nil {
		t.Fatalf("同分片多键 Del 不得被拒: %v", delSame.Err())
	}
	if _, err := p2.Exec(ctx); err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if n, err := delSame.Result(); err != nil || n != 2 {
		t.Fatalf("同分片多键 Del = %d, %v, want 2（端到端删除成功）", n, err)
	}
}

// TestPipeline_Del_RingClosed_UnderlyingErrorReachable 审计 P3-4 收口：
// Ring 关停（零可用分片）时排队期拒绝返回的错误必须**双链可判定**——
// errors.Is(ErrCrossSlotKeys) 保持排队期拒绝契约，底层 pool.ErrClosed 的
// 语义也经 %w 穿透（错误文本含「client is closed」），「客户端关停」不再
// 被跨分片哨兵吞掉。
func TestPipeline_Del_RingClosed_UnderlyingErrorReachable(t *testing.T) {
	_, ringClient, _, _, _ := newFakeShardedClients(t)
	// 关停底层 Ring：GetShardClientForKey 将返回 pool.ErrClosed
	if err := ringClient.Client().Close(); err != nil {
		t.Fatalf("close ring: %v", err)
	}
	pipe := ringClient.Pipeline()
	cmd := pipe.Del(context.Background(), "p342:closed:a", "p342:closed:b")
	err := cmd.Err()
	if err == nil {
		t.Fatal("关停 Ring 上的多键 Del 应在排队期报错，got nil")
	}
	if !errors.Is(err, ErrCrossSlotKeys) {
		t.Fatalf("错误应携带 ErrCrossSlotKeys 哨兵，got %v", err)
	}
	if !strings.Contains(err.Error(), "client is closed") {
		t.Fatalf("底层关停错误应经 %%w 穿透进文本，got %v", err)
	}
}
