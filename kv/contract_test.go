package kv

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/oekit/redisx"
)

// backendFixture 是契约测试的后端夹具：同一套场景跑双后端，逐条钉住语义
// 对齐（#377 的核心承诺）。advance 推进后端时钟（本地=假时钟；miniredis=
// FastForward），供 TTL 场景确定性断言。
type backendFixture struct {
	name    string
	store   Store
	advance func(time.Duration)
}

// newFixtures 起本地 + miniredis 双后端夹具。
func newFixtures(t *testing.T) []backendFixture {
	t.Helper()

	// 本地：可推进闭包时钟 + 关清扫（TTL 断言确定性；清扫 goroutine 会与
	// 测试 goroutine 在时钟变量上构成数据竞争，故关）。
	now := time.Unix(1767225600, 0)
	ls := NewLocalStore(WithClock(func() time.Time { return now }), WithNoSweep())
	t.Cleanup(func() { ls.Close() })

	// redis：miniredis（FastForward 推进内部时钟）。
	mr := miniredis.RunT(t)
	cli, err := redisx.NewClientFromAddr(mr.Addr(), "", 0)
	if err != nil {
		t.Fatalf("redisx.NewClientFromAddr: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close(context.Background()) })

	return []backendFixture{
		{name: "local", store: ls, advance: func(d time.Duration) { now = now.Add(d) }},
		{name: "redis", store: &RedisStore{cli: cli}, advance: mr.FastForward},
	}
}

// TestContractBasics 双后端契约：读/写/覆盖/删除计数/永久键。
func TestContractBasics(t *testing.T) {
	for _, fx := range newFixtures(t) {
		t.Run(fx.name, func(t *testing.T) {
			ctx := context.Background()
			s := fx.store

			// miss 三态。
			v, found, err := s.GetString(ctx, "nope")
			if err != nil || found || v != "" {
				t.Fatalf("miss 应 (\"\",false,nil), got (%q,%v,%v)", v, found, err)
			}

			// 写读回 + 覆盖。
			if serr := s.SetString(ctx, "k", "v1", 0); serr != nil {
				t.Fatalf("SetString: %v", serr)
			}
			if v, found, _ = s.GetString(ctx, "k"); !found || v != "v1" {
				t.Fatalf("命中应 (v1,true), got (%q,%v)", v, found)
			}
			if serr := s.SetString(ctx, "k", "v2", 0); serr != nil {
				t.Fatalf("SetString 覆盖: %v", serr)
			}
			if v, _, _ := s.GetString(ctx, "k"); v != "v2" {
				t.Fatalf("覆盖后应 v2, got %q", v)
			}

			// 永久键不受时间推进影响（ttl=0 口径）。
			fx.advance(time.Hour)
			if v, found, _ := s.GetString(ctx, "k"); !found || v != "v2" {
				t.Fatalf("永久键不应过期, got (%q,%v)", v, found)
			}

			// Del 计数：存在的删 1、不存在的计 0。
			n, err := s.Del(ctx, "k", "ghost")
			if err != nil || n != 1 {
				t.Fatalf("Del 应删 1 计 1, got (%d,%v)", n, err)
			}
			if _, found, _ := s.GetString(ctx, "k"); found {
				t.Fatal("Del 后应 miss")
			}
		})
	}
}

// TestContractTTL 双后端契约：TTL 到点即逝 + Expire 覆盖/重置 + EXPIRE 非
// 正 TTL 的立即删除语义。
func TestContractTTL(t *testing.T) {
	for _, fx := range newFixtures(t) {
		t.Run(fx.name, func(t *testing.T) {
			ctx := context.Background()
			s := fx.store

			if err := s.SetString(ctx, "tk", "v", 30*time.Second); err != nil {
				t.Fatalf("SetString: %v", err)
			}
			// 未到期仍在。
			fx.advance(29 * time.Second)
			if _, found, _ := s.GetString(ctx, "tk"); !found {
				t.Fatal("29s 时键应仍在")
			}
			// 到点即逝（advance 到 31s > ttl 30s）。
			fx.advance(2 * time.Second)
			if _, found, _ := s.GetString(ctx, "tk"); found {
				t.Fatal("31s 时键应已过期")
			}

			// Expire：不存在 ⇒ false。
			if ok, err := s.Expire(ctx, "ghost", time.Minute); err != nil || ok {
				t.Fatalf("不存在键 Expire 应 (false,nil), got (%v,%v)", ok, err)
			}
			// Expire 覆盖剩余 TTL。
			if err := s.SetString(ctx, "ek", "v", time.Hour); err != nil {
				t.Fatalf("SetString: %v", err)
			}
			if ok, err := s.Expire(ctx, "ek", time.Minute); err != nil || !ok {
				t.Fatalf("Expire 应 (true,nil), got (%v,%v)", ok, err)
			}
			fx.advance(59 * time.Second)
			if _, found, _ := s.GetString(ctx, "ek"); !found {
				t.Fatal("59s 时键应仍在（Expire 已重置为 1m）")
			}
			fx.advance(2 * time.Second)
			if _, found, _ := s.GetString(ctx, "ek"); found {
				t.Fatal("Expire 重置后 61s 应过期")
			}
			// Expire ttl<=0 ⇒ 立即删除且返回 true（redis EXPIRE 口径）。
			if err := s.SetString(ctx, "dz", "v", 0); err != nil {
				t.Fatalf("SetString: %v", err)
			}
			if ok, err := s.Expire(ctx, "dz", 0); err != nil || !ok {
				t.Fatalf("Expire 0 应立即删除并返回 true, got (%v,%v)", ok, err)
			}
			if _, found, _ := s.GetString(ctx, "dz"); found {
				t.Fatal("Expire 0 后应已删除")
			}
		})
	}
}

// TestContractHash 双后端契约：散列读/写/覆盖/删字段/删光即键消失/类型互斥
// /Expire 过期连带字段。
func TestContractHash(t *testing.T) {
	for _, fx := range newFixtures(t) {
		t.Run(fx.name, func(t *testing.T) {
			ctx := context.Background()
			s := fx.store

			// miss 三态。
			if v, found, err := s.HGetString(ctx, "nope", "f"); err != nil || found || v != "" {
				t.Fatalf("hash miss 应三态归一, got (%q,%v,%v)", v, found, err)
			}
			// 写读回 + 字段覆盖。
			if err := s.HSet(ctx, "h", "f1", "a"); err != nil {
				t.Fatalf("HSet: %v", err)
			}
			if err := s.HSet(ctx, "h", "f2", "b"); err != nil {
				t.Fatalf("HSet: %v", err)
			}
			if v, found, _ := s.HGetString(ctx, "h", "f1"); !found || v != "a" {
				t.Fatalf("HGet f1 应 (a,true), got (%q,%v)", v, found)
			}
			if err := s.HSet(ctx, "h", "f1", "a2"); err != nil {
				t.Fatalf("HSet 覆盖: %v", err)
			}
			if v, _, _ := s.HGetString(ctx, "h", "f1"); v != "a2" {
				t.Fatalf("覆盖后应 a2, got %q", v)
			}

			// HDel：删存在的计 1、不存在的计 0；删光后键消失。
			n, err := s.HDel(ctx, "h", "f2", "ghost")
			if err != nil || n != 1 {
				t.Fatalf("HDel 应删 1 计 1, got (%d,%v)", n, err)
			}
			n, _ = s.HDel(ctx, "h", "f1")
			if n != 1 {
				t.Fatalf("删最后字段应计 1, got %d", n)
			}
			if _, found, _ := s.HGetString(ctx, "h", "f1"); found {
				t.Fatal("字段删光后键应消失")
			}

			// 类型互斥：string key 上散列读、hash key 上 string 读均报错。
			if err := s.SetString(ctx, "str", "v", 0); err != nil {
				t.Fatalf("SetString: %v", err)
			}
			if _, _, err := s.HGetString(ctx, "str", "f"); err == nil {
				t.Fatal("string key 上 HGetString 应报错（WRONGTYPE 口径）")
			}
			if err := s.HSet(ctx, "str", "f", "v"); err == nil {
				t.Fatal("string key 上 HSet 应报错")
			}
			if err := s.HSet(ctx, "hs", "f", "v"); err != nil {
				t.Fatalf("HSet: %v", err)
			}
			if _, _, err := s.GetString(ctx, "hs"); err == nil {
				t.Fatal("hash key 上 GetString 应报错")
			}
			if _, err := s.Del(ctx, "str"); err != nil {
				t.Fatalf("Del: %v", err)
			}

			// 散列 TTL 走 Expire：到期连带全部字段消失。
			if err := s.HSet(ctx, "ht", "f1", "a"); err != nil {
				t.Fatalf("HSet: %v", err)
			}
			if err := s.HSet(ctx, "ht", "f2", "b"); err != nil {
				t.Fatalf("HSet: %v", err)
			}
			if ok, err := s.Expire(ctx, "ht", time.Minute); err != nil || !ok {
				t.Fatalf("hash Expire 应 (true,nil), got (%v,%v)", ok, err)
			}
			fx.advance(30 * time.Second)
			if _, found, _ := s.HGetString(ctx, "ht", "f1"); !found {
				t.Fatal("30s 时字段应仍在")
			}
			fx.advance(31 * time.Second)
			if _, found, _ := s.HGetString(ctx, "ht", "f2"); found {
				t.Fatal("61s 时整键应过期连带字段")
			}
			// 对过期键 HSet = 全新 hash（无 TTL 复活）。
			if err := s.HSet(ctx, "ht", "fresh", "c"); err != nil {
				t.Fatalf("HSet 复活: %v", err)
			}
			if v, found, _ := s.HGetString(ctx, "ht", "fresh"); !found || v != "c" {
				t.Fatalf("复活后新字段应可读, got (%q,%v)", v, found)
			}
			if _, found, _ := s.HGetString(ctx, "ht", "f1"); found {
				t.Fatal("复活后旧字段不应存在")
			}
		})
	}
}

// TestLocalWrongTypeSentinel 本地后端的类型冲突返回 ErrWrongType 哨兵
// （Redis 后端返回 go-redis 的 WRONGTYPE，后端各自值，契约测试只断言
// err != nil）。
func TestLocalWrongTypeSentinel(t *testing.T) {
	ls := NewLocalStore(WithNoSweep())
	t.Cleanup(ls.Close)
	ctx := context.Background()
	if err := ls.SetString(ctx, "s", "v", 0); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ls.HGetString(ctx, "s", "f"); !errors.Is(err, ErrWrongType) {
		t.Fatalf("应返回 ErrWrongType, got %v", err)
	}
	if err := ls.HSet(ctx, "s", "f", "v"); !errors.Is(err, ErrWrongType) {
		t.Fatalf("应返回 ErrWrongType, got %v", err)
	}
}
