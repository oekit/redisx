package redisx

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/alicebob/miniredis/v2"
)

// TestConfigSentinelValidationMatrix 哨兵模式构造期校验矩阵（离线可跑：
// 校验先于拨号 fail-fast，#217 同律）。
func TestConfigSentinelValidationMatrix(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name    string
		cfg     RedisConfig
		wantErr string
	}{
		{
			name:    "缺 masterName",
			cfg:     RedisConfig{Mode: ModeSentinel, SentinelAddrs: []string{"s1:26379"}},
			wantErr: "masterName is empty",
		},
		{
			name:    "缺 sentinelAddrs",
			cfg:     RedisConfig{Mode: ModeSentinel, MasterName: "mymaster"},
			wantErr: "sentinelAddrs is empty",
		},
		{
			name:    "sentinelAddrs 含空项",
			cfg:     RedisConfig{Mode: ModeSentinel, MasterName: "mymaster", SentinelAddrs: []string{"s1:26379", " "}},
			wantErr: "sentinelAddrs[1] is empty",
		},
		{
			name:    "未知 mode",
			cfg:     RedisConfig{Mode: "cluster-mode-xyz", Host: "h", Port: 6379},
			wantErr: "unknown redis mode",
		},
		{
			name:    "masterslave 走 NewClientFromConfig 应 fail-loud 指向新构造",
			cfg:     RedisConfig{Mode: ModeMasterSlave, Host: "h", Port: 6379, ReplicaAddrs: []string{"r1:6379"}},
			wantErr: "requires NewMasterReplicaFromConfig",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewClientFromConfig(ctx, tc.cfg)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("应报 %q, got %v", tc.wantErr, err)
			}
		})
	}
}

// TestConfigSingleModeUnchanged 旧配置（无 mode 字段）零改动回归：single
// 缺省语义不变（探活失败 = 连不上，错误口径与历史一致）。
func TestConfigSingleModeUnchanged(t *testing.T) {
	ctx := context.Background()
	_, err := NewClientFromConfig(ctx, RedisConfig{Host: "127.0.0.1", Port: 1, Password: "", DB: 0})
	if err == nil || !strings.Contains(err.Error(), "redis ping failed") {
		t.Fatalf("single 模式探活失败口径应不变, got %v", err)
	}
}

// TestMasterReplicaFromConfig miniredis 双实例：主/从客户端分别可读写、
// 探活全过；校验失败面逐条 fail-fast。
func TestMasterReplicaFromConfig(t *testing.T) {
	ctx := context.Background()
	masterMr := miniredis.RunT(t)
	replicaMr := miniredis.RunT(t)

	cfg := RedisConfig{
		Mode:         ModeMasterSlave,
		Host:         "127.0.0.1",
		Port:         mustPort(t, masterMr),
		Password:     "",
		DB:           0,
		ReplicaAddrs: []string{"127.0.0.1:" + itoa(mustPort(t, replicaMr))},
	}
	master, replicas, err := NewMasterReplicaFromConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("构造失败: %v", err)
	}
	if master == nil || len(replicas) != 1 {
		t.Fatalf("应 1 主 1 从, got (%v, %d replicas)", master, len(replicas))
	}
	// 主写从读（SET 复制语义不在 miniredis 里——两实例独立，各自读写
	// 只证明客户端连通与归属正确）。
	if err := master.Set(ctx, "on-master", "1", 0).Err(); err != nil {
		t.Fatalf("主库写: %v", err)
	}
	if err := replicas[0].Set(ctx, "on-replica", "2", 0).Err(); err != nil {
		t.Fatalf("从库写（miniredis 独立实例）: %v", err)
	}
	if got, _ := master.Get(ctx, "on-master").Result(); got != "1" {
		t.Fatalf("主库读回 %q", got)
	}
}

// TestMasterReplicaValidationMatrix 构造期校验矩阵。
func TestMasterReplicaValidationMatrix(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name    string
		cfg     RedisConfig
		wantErr string
	}{
		{name: "mode 不符", cfg: RedisConfig{Mode: ModeSingle, Host: "h", Port: 6379}, wantErr: "requires mode=masterslave"},
		{name: "缺主库 host", cfg: RedisConfig{Mode: ModeMasterSlave, Port: 6379, ReplicaAddrs: []string{"r:6379"}}, wantErr: "master host is empty"},
		{name: "主库 port 越界", cfg: RedisConfig{Mode: ModeMasterSlave, Host: "h", Port: 0, ReplicaAddrs: []string{"r:6379"}}, wantErr: "out of range"},
		{name: "缺从库", cfg: RedisConfig{Mode: ModeMasterSlave, Host: "h", Port: 6379}, wantErr: "replicaAddrs is empty"},
		{name: "从库含空项", cfg: RedisConfig{Mode: ModeMasterSlave, Host: "h", Port: 6379, ReplicaAddrs: []string{"r1:6379", " "}}, wantErr: "replicaAddrs[1] is empty"},
		{name: "从库非 host:port", cfg: RedisConfig{Mode: ModeMasterSlave, Host: "h", Port: 6379, ReplicaAddrs: []string{"just-host"}}, wantErr: "host:port"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := NewMasterReplicaFromConfig(ctx, tc.cfg)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("应报 %q, got %v", tc.wantErr, err)
			}
		})
	}
	// 从库不可达：探活失败整体失败且回收（不残留半套客户端）。
	cfg := RedisConfig{Mode: ModeMasterSlave, Host: "127.0.0.1", Port: 6379, ReplicaAddrs: []string{"127.0.0.1:1"}}
	if _, _, err := NewMasterReplicaFromConfig(ctx, cfg); err == nil || !strings.Contains(err.Error(), "master-replica probe failed") {
		t.Fatalf("从库探活失败应整体失败, got %v", err)
	}
}

// TestReplicaPicker 轮询序列、空从库回落主库、并发 -race。
func TestReplicaPicker(t *testing.T) {
	master := &Client{}
	r1, r2 := &Client{}, &Client{}
	p, err := NewReplicaPicker(master, []*Client{r1, r2})
	if err != nil {
		t.Fatal(err)
	}
	// 轮询序列：r1, r2, r1, r2...
	for i, want := range []*Client{r1, r2, r1, r2} {
		if got := p.Next(); got != want {
			t.Fatalf("第 %d 次 Next 应轮到 %v, got %v", i+1, want, got)
		}
	}
	// 空从库回落主库。
	p0, err := NewReplicaPicker(master, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := p0.Next(); got != master {
		t.Fatalf("空从库应回落主库, got %v", got)
	}
	// 双空构造期拒绝。
	if _, err := NewReplicaPicker(nil, nil); err == nil {
		t.Fatal("master/replicas 双空应构造期拒绝")
	}
	// 并发：恒非 nil。
	pn, _ := NewReplicaPicker(master, []*Client{r1, r2})
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if c := pn.Next(); c == nil {
					t.Error("Next 恒非 nil")
					return
				}
			}
		}()
	}
	wg.Wait()
}

// TestReplicaPicker_NilReplicaRejected 回归（#418）：replicas 含 nil 元素
// 必须构造期 fail-fast——此前直接放行，Next 返回 nil 击穿「恒非 nil」承诺。
func TestReplicaPicker_NilReplicaRejected(t *testing.T) {
	master := &Client{}
	r1 := &Client{}
	for _, replicas := range [][]*Client{
		{nil},
		{r1, nil},
		{nil, r1},
	} {
		p, err := NewReplicaPicker(master, replicas)
		if err == nil {
			t.Fatalf("NewReplicaPicker(master, %v) = %v, want error（nil 从库须构造期拒绝）", replicas, p)
		}
		if p != nil {
			t.Errorf("NewReplicaPicker on invalid replicas returned non-nil picker: %v", p)
		}
	}
	// master 为 nil 时同样不能接受含 nil 的从库组（否则 Next 恒返回 nil）。
	if _, err := NewReplicaPicker(nil, []*Client{nil}); err == nil {
		t.Fatal("NewReplicaPicker(nil, []*Client{nil}) should return error")
	}
}

// TestReplicaPicker_CopiesReplicasSnapshot 回归（#418）：构造后调用方改写
// 原 replicas 切片不得影响 picker（独立快照；-race 下并发改原切片不产生
// 数据竞争）。轮询顺序在快照上保持不变。
func TestReplicaPicker_CopiesReplicasSnapshot(t *testing.T) {
	master := &Client{}
	r1, r2, r3 := &Client{}, &Client{}, &Client{}
	orig := make([]*Client, 2, 3)
	orig[0], orig[1] = r1, r2
	p, err := NewReplicaPicker(master, orig)
	if err != nil {
		t.Fatalf("NewReplicaPicker: %v", err)
	}
	// 调用方改写原切片（覆盖 + 追加越界）。
	orig[0] = r3
	_ = append(orig, r3)

	// 并发场景：一边反复改写原切片，一边并发 Next——若无快照拷贝，-race 必报。
	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				orig[0] = r3
				orig[1] = r3
			}
		}
	}()
	// 轮询顺序/对象仍来自构造时快照（r1, r2 交替），不会被改穿成 r3。
	for i := 0; i < 100; i++ {
		want := r1
		if i%2 == 1 {
			want = r2
		}
		if got := p.Next(); got != want {
			close(stop)
			wg.Wait()
			t.Fatalf("第 %d 次 Next = %v, want %v（原切片改写不得影响 picker）", i+1, got, want)
		}
	}
	close(stop)
	wg.Wait()
}

func mustPort(t *testing.T, mr *miniredis.Miniredis) int {
	t.Helper()
	p, err := strconv.Atoi(strings.TrimPrefix(mr.Addr(), "127.0.0.1:"))
	if err != nil {
		t.Fatalf("解析 miniredis 端口: %v", err)
	}
	return p
}

func itoa(n int) string { return strconv.Itoa(n) }
