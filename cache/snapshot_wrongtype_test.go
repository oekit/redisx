package cache

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/oekit/logx"
)

// --- v0.18.0 深度审计 P1-4：快照 Lua GET×2 不得吞 WRONGTYPE ---

// TestGetOrLoad_WrongTypeHashEntryNotOverwritten 快照遇到与缓存值类型冲突的
// hash 键：必须返回错误（WRONGTYPE 由 redis.call 上抛），不得把冲突键当
// miss 回源覆盖。旧 MGET 实现对非 string 键返回 nil → 被当 miss → SET 覆盖，
// 这是数据破坏级回归。
func TestGetOrLoad_WrongTypeHashEntryNotOverwritten(t *testing.T) {
	client, mr := newTestRedisClient(t)
	loads := 0
	c := NewRedisCache[testUser](client, RedisConfig[testUser]{
		Prefix: "wt:",
		TTL:    time.Hour,
		Logger: logx.Nop(),
		Source: func(context.Context, string) (*testUser, error) {
			loads++
			return &testUser{Name: "must-not-overwrite"}, nil
		},
	})
	ctx := context.Background()
	fullKey := c.fullKey("hash")
	mr.HSet(fullKey, "field", "keep-me")

	_, err := c.GetOrLoad(ctx, "hash")
	if err == nil {
		t.Fatal("WRONGTYPE 必须作为错误返回（MGET 曾吞成 nil→miss→SET 覆盖）")
	}
	if !strings.Contains(err.Error(), "WRONGTYPE") {
		t.Fatalf("错误应保留 WRONGTYPE 语义: %v", err)
	}
	if !strings.Contains(err.Error(), "cache snapshot") {
		t.Fatalf("错误应带 cache snapshot 上下文: %v", err)
	}
	if loads != 0 {
		t.Fatalf("冲突键不得进入回源路径（loads=%d）", loads)
	}
	if got := mr.HGet(fullKey, "field"); got != "keep-me" {
		t.Fatalf("hash 数据被破坏: got=%q", got)
	}
	if typ := mr.Type(fullKey); typ != "hash" {
		t.Fatalf("条目键类型被改写为 %q, want hash", typ)
	}

	// 纯 Get 单键路径对 WRONGTYPE 同样报错（未被吞成 miss），口径一致。
	if _, err := c.Get(ctx, "hash"); err == nil {
		t.Fatal("Get 单键路径同样不得吞 WRONGTYPE")
	}
}

// TestGetOrLoad_WrongTypeGenKeyReturnsError 世代键被其他类型占用时，快照的
// 第二条 GET 同样上抛错误——不再把「gen 读不出来」当作无世代痕迹放行。
func TestGetOrLoad_WrongTypeGenKeyReturnsError(t *testing.T) {
	client, mr := newTestRedisClient(t)
	loads := 0
	c := NewRedisCache[testUser](client, RedisConfig[testUser]{
		Prefix: "wt:",
		TTL:    time.Hour,
		Logger: logx.Nop(),
		Source: func(context.Context, string) (*testUser, error) {
			loads++
			return &testUser{Name: "must-not-load"}, nil
		},
	})
	ctx := context.Background()
	mr.HSet(c.genKey(c.fullKey("k")), "field", "v")

	_, err := c.GetOrLoad(ctx, "k")
	if err == nil || !strings.Contains(err.Error(), "WRONGTYPE") {
		t.Fatalf("gen 键 WRONGTYPE 应上抛，got %v", err)
	}
	if loads != 0 {
		t.Fatalf("快照失败不得回源（loads=%d）", loads)
	}
	if mr.Exists(c.fullKey("k")) {
		t.Fatal("快照失败不得写入条目")
	}
}
