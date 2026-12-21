package cache

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

// v0.25.0 BREAKING：删除 #258 legacy-upgrade 兼容路径。内置 JSON 下精确
// "null" 不再被特判为 miss，解码恢复标准 json.Unmarshal 语义：
// json.Unmarshal("null", &result) 是无错 no-op ⇒ 返回 &T{} 零值、nil 错误，
// 与其它合法 JSON 字节同口径。本文件钉住该标准语义（取代旧 #258 测试）。

// TestRedisCache_JSONNullFollowsStandardUnmarshal：预置 "null" 字节后 Get
// 走标准 json.Unmarshal 语义（返回零值、非 nil）；GetBytes 原样返回字节。
func TestRedisCache_JSONNullFollowsStandardUnmarshal(t *testing.T) {
	client, mr := newTestRedisClient(t)
	c := NewRedisCache[testUser](client, RedisConfig[testUser]{Prefix: "x:"})
	ctx := context.Background()

	if err := mr.Set("x:legacy", "null"); err != nil {
		t.Fatal(err)
	}

	got, err := c.Get(ctx, "legacy")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got == nil || *got != (testUser{}) {
		t.Fatalf("内置 JSON 下 \"null\" 应还原为零值（标准 json.Unmarshal 语义），got %+v", got)
	}

	raw, err := c.GetBytes(ctx, "legacy")
	if err != nil {
		t.Fatalf("GetBytes: %v", err)
	}
	if string(raw) != "null" {
		t.Fatalf("GetBytes must keep returning raw bytes unchanged, got %q", raw)
	}
}

// TestRedisCache_GetOrLoad_JSONNullIsStandardHit："null" 解码出非 nil 零值
// ⇒ GetOrLoad 视为命中、不调用 Source（标准 json.Unmarshal 语义的自然结果）。
func TestRedisCache_GetOrLoad_JSONNullIsStandardHit(t *testing.T) {
	client, mr := newTestRedisClient(t)
	sourceCalls := 0
	c := NewRedisCache[testUser](client, RedisConfig[testUser]{
		Prefix: "x:",
		TTL:    time.Minute,
		Source: func(ctx context.Context, key string) (*testUser, error) {
			sourceCalls++
			return &testUser{ID: 7, Name: "healed"}, nil
		},
	})
	ctx := context.Background()

	if err := mr.Set("x:legacy", "null"); err != nil {
		t.Fatal(err)
	}

	got, err := c.GetOrLoad(ctx, "legacy")
	if err != nil {
		t.Fatalf("GetOrLoad: %v", err)
	}
	if got == nil || *got != (testUser{}) {
		t.Fatalf("内置 JSON 下 GetOrLoad(\"null\") 应返回零值命中，got %+v", got)
	}
	if sourceCalls != 0 {
		t.Fatalf("零值命中不得触发 Source（标准 json.Unmarshal 语义），calls=%d", sourceCalls)
	}
}

// TestRedisCache_MGet_JSONNullIncluded："null" 按正常解码进入 MGet 结果
// （零值条目），同批真实键照常命中。
func TestRedisCache_MGet_JSONNullIncluded(t *testing.T) {
	client, mr := newTestRedisClient(t)
	c := NewRedisCache[testUser](client, RedisConfig[testUser]{Prefix: "x:"})
	ctx := context.Background()

	if err := mr.Set("x:legacy", "null"); err != nil {
		t.Fatal(err)
	}
	if err := c.Set(ctx, "real", &testUser{ID: 3, Name: "real"}); err != nil {
		t.Fatal(err)
	}

	got, err := c.MGet(ctx, "legacy", "real", "missing")
	if err != nil {
		t.Fatalf("MGet: %v", err)
	}
	if v, ok := got["legacy"]; !ok || v == nil || *v != (testUser{}) {
		t.Fatalf("\"null\" 应按标准解码为零值条目进入 MGet 结果，got (%+v, hit=%v)", v, ok)
	}
	if v := got["real"]; v == nil || v.ID != 3 || v.Name != "real" {
		t.Fatalf("real key must still hit, got %+v", v)
	}
	if len(got) != 2 {
		t.Fatalf("expected legacy+real in result, got %d entries: %+v", len(got), got)
	}
}

// TestRedisCache_JSONNull_CustomCodecOwnsSemantics：注入自定义编解码器时
// "null" 一律按调用方定义的语义处理，本实现不替它解释。
func TestRedisCache_JSONNull_CustomCodecOwnsSemantics(t *testing.T) {
	client, mr := newTestRedisClient(t)
	c := NewRedisCache[testUser](client, RedisConfig[testUser]{
		Prefix: "x:",
		Serializer: func(v *testUser) ([]byte, error) {
			return json.Marshal(v)
		},
		Deserializer: func(data []byte, v *testUser) error {
			if string(data) == "null" {
				*v = testUser{ID: 99, Name: "custom-null"}
				return nil
			}
			return json.Unmarshal(data, v)
		},
	})
	ctx := context.Background()

	if err := mr.Set("x:custom", "null"); err != nil {
		t.Fatal(err)
	}

	got, err := c.Get(ctx, "custom")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got == nil || got.ID != 99 || got.Name != "custom-null" {
		t.Fatalf("custom deserializer must own the \"null\" semantics, got %+v", got)
	}
}
