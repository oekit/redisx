package redisx

import (
	"context"
	"testing"
	"time"

	"github.com/oekit/pkg/errors"
	"github.com/redis/go-redis/v9"
)

// TestGetDel（redisx#78）：一次性取即删核销——取到值且键被删除，
// 再取回 redis.Nil；键经 convertKey（与其它单发命令同口径）。
func TestGetDel(t *testing.T) {
	c, mr := newTestClient(t, "app")
	ctx := context.Background()
	if err := c.Set(ctx, "token", "t1", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}

	v, err := c.GetDel(ctx, "token").Result()
	if err != nil || v != "t1" {
		t.Fatalf("GetDel 应取到 t1，got %q err=%v", v, err)
	}
	if mr.Exists("app:token") {
		t.Error("取即删后物理键 app:token 应已删除")
	}
	for _, k := range mr.Keys() {
		if k == "token" {
			t.Errorf("裸键 %q 存在：GetDel 漏了 convertKey", k)
		}
	}

	// 恰好一次核销：第二次取回 redis.Nil
	if _, err := c.GetDel(ctx, "token").Result(); !errors.Is(err, redis.Nil) {
		t.Errorf("缺失键应回 redis.Nil，got %v", err)
	}
}

func TestPipeline_GetDel_UsesPrefix(t *testing.T) {
	c, mr := newTestClient(t, "app")
	ctx := context.Background()
	if err := c.Set(ctx, "tk", "v1", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}

	p := c.Pipeline()
	getdel := p.GetDel(ctx, "tk")
	if _, err := p.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	if v, err := getdel.Result(); err != nil || v != "v1" {
		t.Errorf("管道 GetDel 应取到 v1，got %q err=%v", v, err)
	}
	if mr.Exists("app:tk") || mr.Exists("tk") {
		t.Errorf("取即删后键应已删除，实际 keys=%v", mr.Keys())
	}
}
