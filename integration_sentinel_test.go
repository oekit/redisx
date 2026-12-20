package redisx

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

// 真哨兵集成（env-gated，缺省跳过）：
//
//	REDISX_TEST_SENTINEL_ADDRS="s1:26379,s2:26379" \
//	REDISX_TEST_SENTINEL_MASTER="mymaster" \
//	[REDISX_TEST_SENTINEL_PASSWORD=...] \
//	go test -run TestSentinelIntegration ./...
//
// 断言：sentinel 模式构造 + Ping + 一次 Set/Get 往返（写主库经哨兵寻址）。
func TestSentinelIntegration(t *testing.T) {
	addrs := os.Getenv("REDISX_TEST_SENTINEL_ADDRS")
	master := os.Getenv("REDISX_TEST_SENTINEL_MASTER")
	if addrs == "" || master == "" {
		t.Skip("REDISX_TEST_SENTINEL_* 未设置，跳过真哨兵集成")
	}
	sentinelAddrs := make([]string, 0, 4)
	for _, a := range strings.Split(addrs, ",") {
		sentinelAddrs = append(sentinelAddrs, os.ExpandEnv(strings.TrimSpace(a)))
	}
	ctx := context.Background()
	client, err := NewClientFromConfig(ctx, RedisConfig{
		Mode:          ModeSentinel,
		MasterName:    os.ExpandEnv(master),
		SentinelAddrs: sentinelAddrs,
		Password:      os.Getenv("REDISX_TEST_SENTINEL_PASSWORD"),
	})
	if err != nil {
		t.Fatalf("哨兵模式构造: %v", err)
	}
	t.Cleanup(func() { _ = client.Close(ctx) })
	if err := client.Set(ctx, "redisx:sentinel-it", "ok", time.Minute).Err(); err != nil {
		t.Fatalf("写: %v", err)
	}
	if got, err := client.Get(ctx, "redisx:sentinel-it").Result(); err != nil || got != "ok" {
		t.Fatalf("读回: got %q err %v", got, err)
	}
}
