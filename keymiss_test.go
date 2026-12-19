package redisx

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// TestGetString_HitAndPrefix（#375）：命中返回 (value, true, nil)；物理键
// 走 convertKey 前缀，与 Get 同口径——再拼一次前缀的 key 读不到（证明前缀
// 语义一致，不是裸路径）。
func TestGetString_HitAndPrefix(t *testing.T) {
	c, mr := newTestClient(t, "app")
	ctx := context.Background()
	if err := c.Set(ctx, "k", "v", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}

	v, found, err := c.GetString(ctx, "k")
	if err != nil || !found || v != "v" {
		t.Fatalf("GetString 命中 = (%q, %v, %v)，want (v, true, nil)", v, found, err)
	}
	if !mr.Exists("app:k") {
		t.Fatalf("物理键 app:k 应存在（keys=%v）", mr.Keys())
	}
	if _, found, _ := c.GetString(ctx, "app:k"); found {
		t.Error("再拼一次前缀的 key 不应命中：GetString 应与 Get 同口径套前缀")
	}
}

// TestGetString_Miss：服务端 Nil 归一为 ("", false, nil)——熔断器视角是
// 「不是故障」。
func TestGetString_Miss(t *testing.T) {
	c, _ := newTestClient(t, "app")
	ctx := context.Background()

	v, found, err := c.GetString(ctx, "never-set")
	if err != nil {
		t.Fatalf("key miss 不得返回 error，got %v", err)
	}
	if found {
		t.Error("key miss 应 found=false")
	}
	if v != "" {
		t.Errorf("key miss 应返回空值，got %q", v)
	}
}

// TestHGetString_HitAndMiss：命中 (v1, true, nil)；缺字段、缺 hash 同为
// miss 归一 (false, nil)。
func TestHGetString_HitAndMiss(t *testing.T) {
	c, _ := newTestClient(t, "app")
	ctx := context.Background()
	if err := c.HSet(ctx, "h", "f1", "v1").Err(); err != nil {
		t.Fatal(err)
	}

	v, found, err := c.HGetString(ctx, "h", "f1")
	if err != nil || !found || v != "v1" {
		t.Fatalf("HGetString 命中 = (%q, %v, %v)，want (v1, true, nil)", v, found, err)
	}
	if _, found, err := c.HGetString(ctx, "h", "missing"); err != nil || found {
		t.Errorf("缺字段应 (false, nil)，got found=%v err=%v", found, err)
	}
	if _, found, err := c.HGetString(ctx, "no-such-hash", "f1"); err != nil || found {
		t.Errorf("缺 hash 应 (false, nil)，got found=%v err=%v", found, err)
	}
}

// TestGetString_ServerErrorPassthrough：服务端错误原样返回——不被归一成
// key miss（熔断器须可识别失败），也不被包装（错误串与底层 Get 一致）。
func TestGetString_ServerErrorPassthrough(t *testing.T) {
	c, mr := newTestClient(t, "app")
	ctx := context.Background()
	mr.SetError("boom")

	raw := c.Get(ctx, "k").Err() // 底层原样错误作对照
	if raw == nil {
		t.Fatal("SetError 后底层 Get 应报错")
	}

	_, found, err := c.GetString(ctx, "k")
	if err == nil {
		t.Fatal("服务端错误必须原样返回，不得吞掉")
	}
	if found {
		t.Error("错误路径 found 必须为 false")
	}
	if IsNil(err) {
		t.Errorf("服务端错误不得被归一成 key miss：%v", err)
	}
	if err.Error() != raw.Error() {
		t.Errorf("错误应原样透传（无包装）：GetString=%q 底层 Get=%q", err.Error(), raw.Error())
	}

	if _, found, err := c.HGetString(ctx, "h", "f"); err == nil || found || IsNil(err) {
		t.Errorf("HGetString 同样应原样透传服务端错误，got found=%v err=%v", found, err)
	}
}

// TestGetString_ConnectionErrorPassthrough：连接错误原样返回，不归一成
// miss——错误源换成网络层也必须可识别为故障。
func TestGetString_ConnectionErrorPassthrough(t *testing.T) {
	c, err := NewClient(&redis.UniversalOptions{
		Addrs:        []string{"127.0.0.1:1"}, // 不可达
		DialTimeout:  100 * time.Millisecond,
		ReadTimeout:  100 * time.Millisecond,
		WriteTimeout: 100 * time.Millisecond,
		PoolTimeout:  100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = c.Close(context.Background()) }()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, found, err := c.GetString(ctx, "k")
	if err == nil {
		t.Fatal("不可达地址应返回连接错误")
	}
	if found {
		t.Error("错误路径 found 必须为 false")
	}
	if IsNil(err) {
		t.Errorf("连接错误不得被归一成 key miss：%v", err)
	}
}

// TestIsNil：只认 redis.Nil；穿透 %w 包装（业务封装后仍可判定）；nil 与
// 普通错误均为 false。
func TestIsNil(t *testing.T) {
	if !IsNil(redis.Nil) {
		t.Error("IsNil(redis.Nil) 应为 true")
	}
	if !IsNil(fmt.Errorf("load user: %w", redis.Nil)) {
		t.Error("IsNil 应穿透 fmt.Errorf(%w) 包装")
	}
	if IsNil(nil) {
		t.Error("IsNil(nil) 应为 false")
	}
	if IsNil(errors.New("boom")) {
		t.Error("IsNil(普通错误) 应为 false")
	}
}
