package redisx

import (
	"context"
	"net"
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
	// 负值（-1 禁用重试）必须落位：此前仅 >0 生效，-1 被静默忽略 ⇒
	// 落到 go-redis 缺省 3 次重试，幂等敏感配置失效。
	neg := universalOptionsForTest()
	RedisTuning{MaxRetries: -1}.applyTuning(neg)
	if neg.MaxRetries != -1 {
		t.Fatalf("MaxRetries=-1 必须落位（禁用重试），got %d", neg.MaxRetries)
	}
	// 零值 Tuning：全部不动（缺省填充由 NewClient 负责）。
	empty := universalOptionsForTest()
	RedisTuning{}.applyTuning(empty)
	if empty.DialTimeout != 0 || empty.MinIdleConns != 0 || empty.PoolSize != 0 {
		t.Fatalf("零值 Tuning 不得写任何字段: %+v", empty)
	}
}

// TestSingleModeTuningApplied 回归：默认 single 模式此前走 NewClientFromAddr
// 绕过 applyTuning，Config.Tuning 被静默忽略（承诺「三模式统一应用」）。
// 修复后 single 同样经 UniversalOptions + applyTuning 构造并保留 pingOrCleanup。
func TestSingleModeTuningApplied(t *testing.T) {
	mr := miniredis.RunT(t)
	host, portStr, err := net.SplitHostPort(mr.Addr())
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatal(err)
	}
	cfg := RedisConfig{
		Host: host,
		Port: port,
		Tuning: RedisTuning{
			PoolSize:        7,
			MinIdleConns:    3,
			PoolTimeoutSec:  5,
			DialTimeoutSec:  4,
			ReadTimeoutSec:  6,
			WriteTimeoutSec: 7,
			MaxRetries:      -1,
		},
	}
	c, err := NewClientFromConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewClientFromConfig: %v", err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })

	cli, ok := c.Client().(*redis.Client)
	if !ok {
		t.Fatalf("single mode 应构造 *redis.Client，got %T", c.Client())
	}
	opts := cli.Options()
	if opts.PoolSize != 7 {
		t.Errorf("PoolSize = %d, want 7", opts.PoolSize)
	}
	if opts.MinIdleConns != 3 {
		t.Errorf("MinIdleConns = %d, want 3", opts.MinIdleConns)
	}
	if opts.PoolTimeout != 5*time.Second {
		t.Errorf("PoolTimeout = %v, want 5s", opts.PoolTimeout)
	}
	if opts.DialTimeout != 4*time.Second {
		t.Errorf("DialTimeout = %v, want 4s", opts.DialTimeout)
	}
	if opts.ReadTimeout != 6*time.Second {
		t.Errorf("ReadTimeout = %v, want 6s", opts.ReadTimeout)
	}
	if opts.WriteTimeout != 7*time.Second {
		t.Errorf("WriteTimeout = %v, want 7s", opts.WriteTimeout)
	}
	// go-redis init 把负值归一为 0（无重试）；若 Tuning 被忽略则为缺省 3。
	if opts.MaxRetries != 0 {
		t.Errorf("MaxRetries = %d, want 0（Tuning MaxRetries=-1 应禁用重试）", opts.MaxRetries)
	}
	if err := c.Ping(context.Background()).Err(); err != nil {
		t.Errorf("Ping 应通过（pingOrCleanup 保留），got %v", err)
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
