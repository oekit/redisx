package kv

import (
	"context"
	"errors"
	"fmt"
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

// fakeRedisError 实现 go-redis 的 redis.Error 接口（RedisError() 标记方法），
// 用于离线覆盖错误归一判定（不依赖真实 Redis / miniredis）。
type fakeRedisError string

func (e fakeRedisError) Error() string { return string(e) }
func (fakeRedisError) RedisError()     {}

// TestWrapTypeErrTypedDetection 钉住类型化 WRONGTYPE 判定（go-redis
// redis.HasErrorPrefix）：后缀/包装/KVRocks ERR 前缀均正确归一，普通错误
// 不靠文案巧合误判。
func TestWrapTypeErrTypedDetection(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want error
	}{
		{"nil", nil, nil},
		{"typed wrongtype", fakeRedisError("WRONGTYPE Operation against a key holding the wrong kind of value"), pkgkv.ErrWrongType},
		{"kvr dbs err prefix", fakeRedisError("ERR WRONGTYPE Operation against a key holding the wrong kind of value"), pkgkv.ErrWrongType},
		{"wrapped typed wrongtype", fmt.Errorf("hget failed: %w", fakeRedisError("WRONGTYPE Operation against a key holding the wrong kind of value")), pkgkv.ErrWrongType},
		{"plain error with same text is not redis error", errors.New("WRONGTYPE Operation against a key holding the wrong kind of value"), errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")},
		{"other redis error", fakeRedisError("ERR wrong number of arguments"), fakeRedisError("ERR wrong number of arguments")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := wrapTypeErr(tc.err)
			if tc.err == nil {
				if got != nil {
					t.Fatalf("wrapTypeErr(nil) = %v, want nil", got)
				}
				return
			}
			if tc.want == pkgkv.ErrWrongType {
				if !errors.Is(got, pkgkv.ErrWrongType) {
					t.Fatalf("wrapTypeErr(%v) = %v, want pkgkv.ErrWrongType", tc.err, got)
				}
				return
			}
			if errors.Is(got, pkgkv.ErrWrongType) {
				t.Fatalf("wrapTypeErr(%v) = %v, must not be pkgkv.ErrWrongType", tc.err, got)
			}
			if got == nil {
				t.Fatalf("wrapTypeErr(%v) = nil, want passthrough", tc.err)
			}
		})
	}
}

// TestWrongTypeWrappedErrorStillNormalized 真实 go-redis 错误经 %w 包装后
// 仍能归一（errors.Is 判定透传）。
func TestWrongTypeWrappedErrorStillNormalized(t *testing.T) {
	s, _ := newMiniredisStore(t)
	ctx := context.Background()
	if err := s.SetString(ctx, "wrapped", "v", 0); err != nil {
		t.Fatal(err)
	}
	// 直接走 redis 命令拿原始 WRONGTYPE，再套一层 %w 包装
	rs := s.(*RedisStore)
	_, raw := rs.cli.HGet(ctx, "wrapped", "f").Result()
	if raw == nil {
		t.Fatal("expected WRONGTYPE from HGet on string key")
	}
	wrapped := fmt.Errorf("outer: %w", raw)
	if !errors.Is(wrapTypeErr(wrapped), pkgkv.ErrWrongType) {
		t.Fatalf("包装后的 WRONGTYPE 应归一为 pkgkv.ErrWrongType, got %v", wrapTypeErr(wrapped))
	}
}
