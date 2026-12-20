package kv

import (
	"context"
	"errors"
	"testing"

	"github.com/alicebob/miniredis/v2"
	pkgkv "github.com/oekit/pkg/kv"
	"github.com/oekit/pkg/kv/kvtest"
	"github.com/oekit/redisx"
)

// newMiniredisStore 起 miniredis + 适配器，返回 Store 与 FastForward 推进
// （TTL 场景的确定性来源）。
func newMiniredisStore(t *testing.T) (pkgkv.Store, kvtest.Advance) {
	t.Helper()
	mr := miniredis.RunT(t)
	cli, err := redisx.NewClientFromAddr(mr.Addr(), "", 0)
	if err != nil {
		t.Fatalf("NewClientFromAddr: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close(context.Background()) })
	return &RedisStore{cli: cli}, mr.FastForward
}

// TestContractRedisBackend 契约套件对 Redis 后端全量跑（与 LocalStore 同
// 一套场景——语义对齐的证据由 kvtest 套件权威化）。
func TestContractRedisBackend(t *testing.T) {
	kvtest.Run(t, newMiniredisStore)
}

// TestNewRedisStoreNilFailFast nil 客户端构造期拒绝。
func TestNewRedisStoreNilFailFast(t *testing.T) {
	if _, err := NewRedisStore(nil); err == nil {
		t.Fatal("nil 客户端应构造期拒绝")
	}
}

// TestWrongTypeNormalizedToSentinel redis 的 WRONGTYPE 在边界归一为
// pkgkv.ErrWrongType（errors.Is 跨后端一致——契约套件双后端同断言）。
func TestWrongTypeNormalizedToSentinel(t *testing.T) {
	s, _ := newMiniredisStore(t)
	ctx := context.Background()
	if err := s.SetString(ctx, "s", "v", 0); err != nil {
		t.Fatal(err)
	}
	if err := s.HSet(ctx, "s", "f", "v"); err == nil || !errors.Is(err, pkgkv.ErrWrongType) {
		t.Fatalf("redis WRONGTYPE 应归一为 pkgkv.ErrWrongType, got %v", err)
	}
	if _, _, err := s.HGetString(ctx, "s", "f"); !errors.Is(err, pkgkv.ErrWrongType) {
		t.Fatalf("HGet 同口径归一, got %v", err)
	}
}
