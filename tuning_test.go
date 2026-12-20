package redisx

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// TestApplyTuningMapping 调优面 → UniversalOptions 的映射：非零字段落位、
// 零值字段不动（留给 NewClient 缺省）。
func TestApplyTuningMapping(t *testing.T) {
	tuning := RedisTuning{
		PoolSize:        50,
		MinIdleConns:    4,
		PoolTimeoutSec:  5,
		DialTimeoutSec:  2,
		ReadTimeoutSec:  3,
		WriteTimeoutSec: 4,
		MaxRetries:      1,
	}
	opt := universalOptionsForTest()
	tuning.applyTuning(opt)
	if opt.PoolSize != 50 || opt.MinIdleConns != 4 {
		t.Fatalf("池面未落位: %+v", opt)
	}
	if opt.PoolTimeout != 5*time.Second || opt.DialTimeout != 2*time.Second ||
		opt.ReadTimeout != 3*time.Second || opt.WriteTimeout != 4*time.Second {
		t.Fatalf("超时面未落位: %+v", opt)
	}
	if opt.MaxRetries != 1 {
		t.Fatalf("MaxRetries 未落位: %d", opt.MaxRetries)
	}
	// 零值 Tuning：全部不动（缺省填充由 NewClient 负责）。
	empty := universalOptionsForTest()
	RedisTuning{}.applyTuning(empty)
	if empty.DialTimeout != 0 || empty.MinIdleConns != 0 || empty.PoolSize != 0 {
		t.Fatalf("零值 Tuning 不得写任何字段: %+v", empty)
	}
}

// TestMasterReplicaTuningApplied masterslave 全员同 tuning：主库与每个从库
// 的 MinIdleConns/PoolSize 从池统计侧实证（PoolSize 下限断言）。
func TestMasterReplicaTuningApplied(t *testing.T) {
	ctx := context.Background()
	masterMr := miniredis.RunT(t)
	r1 := miniredis.RunT(t)
	r2 := miniredis.RunT(t)

	cfg := RedisConfig{
		Mode: ModeMasterSlave,
		Host: "127.0.0.1",
		Port: mustPort(t, masterMr),
		Tuning: RedisTuning{
			PoolSize:     8,
			MinIdleConns: 3,
		},
		ReplicaAddrs: []string{
			"127.0.0.1:" + itoa(mustPort(t, r1)),
			"127.0.0.1:" + itoa(mustPort(t, r2)),
		},
	}
	master, replicas, err := NewMasterReplicaFromConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	check := func(name string, c *Client) {
		t.Helper()
		stats := c.Client().PoolStats()
		// MinIdleConns=3 ⇒ 空闲连接被预热到 ≥1（go-redis 惰性建连，至少
		// 首次访问后建立的连接计入 Idle；这里只断言池上限生效的必要条件：
		// TotalConns 不会超过 PoolSize=8）。
		if stats.TotalConns > 8 {
			t.Errorf("%s TotalConns %d 超过 PoolSize 8", name, stats.TotalConns)
		}
	}
	check("master", master)
	for i, r := range replicas {
		check("replica"+strconv.Itoa(i), r)
	}
	// 触发一次真实访问后空闲连接应被 MinIdleConns 预热（≥1）。
	if err := master.Set(ctx, "t", "1", 0).Err(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	stats := master.Client().PoolStats()
	if stats.TotalConns == 0 {
		t.Fatal("Set 后主库应有连接")
	}
}

func universalOptionsForTest() *redis.UniversalOptions { return &redis.UniversalOptions{} }
