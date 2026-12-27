package redisx

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"time"

	pkgerrors "github.com/oekit/pkg/errors"

	"github.com/oekit/pkg/contextx"
	"github.com/redis/go-redis/v9"
)

// RedisConfig 是 Redis 连接配置，可直接从 YAML 反序列化。
//
// Host/Port 必填（redisx#217）：Host 为空或 Port 越界时 NewClientFromConfig
// 构造期 fail-fast 返回 error——漏配 redis.host 不是错误而是「改连本机」
// （":6379" 经 Go dial 解析为回环），本地恰好有 Redis 时 Ping 通过、数据
// 写进错误实例且零日志。
type RedisConfig struct {
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	Password string `yaml:"password"`
	DB       int    `yaml:"db"`

	// Mode 是部署拓扑："" 或 "single"（缺省，单节点）/"sentinel"（哨兵）/
	// "masterslave"（主从，走 NewMasterReplicaFromConfig）。旧配置无此
	// 字段 ⇒ 零值 = single，行为与历史完全一致（#387）。
	Mode RedisMode `yaml:"mode"`

	// MasterName 是哨兵模式的 master 名称（sentinel 模式必填）。
	MasterName string `yaml:"masterName"`

	// SentinelAddrs 是哨兵节点地址组（sentinel 模式必填，≥1 个）。
	SentinelAddrs []string `yaml:"sentinelAddrs"`

	// ReplicaAddrs 是主从模式的从库地址组（masterslave 模式必填，≥1 个）；
	// 主库即 Host/Port。
	ReplicaAddrs []string `yaml:"replicaAddrs"`

	// Tuning 是连接池与超时调优（可选；零值字段 = 不设置 ⇒ 落到 NewClient
	// 的生产缺省：DialTimeout 3s / Read·Write 2s / PoolTimeout 3s /
	// MinIdleConns 2 / PoolSize go-redis 缺省 10*GOMAXPROCS）。三种模式的
	// 全部客户端（含 masterslave 的主库与每个从库）统一应用同一份 Tuning。
	Tuning RedisTuning `yaml:"tuning"`
}

// RedisTuning 是连接池与超时的调优面（yaml 可调；#387 跟进）。零值字段
// 不设置——NewClient 只对零值字段填生产缺省，显式值必然覆盖缺省。
//
// 字段语义与 go-redis 同名选项一一对应（秒单位，yaml 友好）：
//   - PoolSize：连接池上限（0 = go-redis 缺省 10*GOMAXPROCS）；
//   - MinIdleConns：最小空闲连接（0 = 缺省 2）；
//   - PoolTimeoutSec：池等待超时秒数（0 = 缺省 3s——池满时最多等这么久）；
//   - DialTimeoutSec：拨号超时秒数（0 = 缺省 3s）；
//   - ReadTimeoutSec：单命令读超时秒数（0 = 缺省 2s）；
//   - WriteTimeoutSec：单命令写超时秒数（0 = 缺省 2s）；
//   - MaxRetries：网络错误重试次数（0 = go-redis 缺省 3；负值如 -1 =
//     禁用重试，适用于幂等敏感场景；go-redis 将任意负值归一为 0 次重试）。
type RedisTuning struct {
	PoolSize        int `yaml:"poolSize"`
	MinIdleConns    int `yaml:"minIdleConns"`
	PoolTimeoutSec  int `yaml:"poolTimeoutSec"`
	DialTimeoutSec  int `yaml:"dialTimeoutSec"`
	ReadTimeoutSec  int `yaml:"readTimeoutSec"`
	WriteTimeoutSec int `yaml:"writeTimeoutSec"`
	MaxRetries      int `yaml:"maxRetries"`
}

// applyTuning 把调优面写到 UniversalOptions（仅非零字段；零值留给
// NewClient 的缺省填充——显式值必然覆盖缺省的机制由此成立）。
func (t RedisTuning) applyTuning(o *redis.UniversalOptions) {
	if t.PoolSize > 0 {
		o.PoolSize = t.PoolSize
	}
	if t.MinIdleConns > 0 {
		o.MinIdleConns = t.MinIdleConns
	}
	if t.PoolTimeoutSec > 0 {
		o.PoolTimeout = time.Duration(t.PoolTimeoutSec) * time.Second
	}
	if t.DialTimeoutSec > 0 {
		o.DialTimeout = time.Duration(t.DialTimeoutSec) * time.Second
	}
	if t.ReadTimeoutSec > 0 {
		o.ReadTimeout = time.Duration(t.ReadTimeoutSec) * time.Second
	}
	if t.WriteTimeoutSec > 0 {
		o.WriteTimeout = time.Duration(t.WriteTimeoutSec) * time.Second
	}
	if t.MaxRetries != 0 {
		o.MaxRetries = t.MaxRetries
	}
}

// RedisMode 是 Redis 部署拓扑。零值 "" 等价 ModeSingle（旧配置零改动）。
type RedisMode string

const (
	// ModeSingle 单节点（缺省）：直连 Host:Port。
	ModeSingle RedisMode = "single"
	// ModeSentinel 哨兵：MasterName + SentinelAddrs → go-redis 原生
	// FailoverClient（自动主从切换）。
	ModeSentinel RedisMode = "sentinel"
	// ModeMasterSlave 主从（无哨兵）：Host/Port 为主库，ReplicaAddrs 为
	// 从库组——走 NewMasterReplicaFromConfig（客户端层不做读写分拆，
	// 读选择用 ReplicaPicker 原语）。
	ModeMasterSlave RedisMode = "masterslave"
)

// normalize 归一模式：零值视为 single；未知值报错（拼错配置键不能静默
// 降级成单节点连错实例）。
func (c RedisConfig) normalize() (RedisMode, error) {
	switch m := strings.ToLower(string(c.Mode)); m {
	case "", string(ModeSingle):
		return ModeSingle, nil
	case string(ModeSentinel):
		return ModeSentinel, nil
	case string(ModeMasterSlave):
		return ModeMasterSlave, nil
	default:
		return "", pkgerrors.Newf("redisx: unknown redis mode %q (config key redis.mode; expect single/sentinel/masterslave)", string(c.Mode))
	}
}

// NewClientFromConfig 从配置创建 Redis 客户端（构造后立即 Ping 验证连通性）。
//
// 构造期校验（redisx#217）：Host 为空、Port 不在 1..65535 时直接返回 error，
// 不发起任何拨号——避免漏配 redis.host 时 ":6379" 静默连本机、Ping 通过后
// 写错实例。地址用 net.JoinHostPort 拼接，Host 为 IPv6 字面量（如 "::1"）
// 时正确括号化为 "[::1]:6379"（"%s:%d" 会拼出非法地址，错误停在 dial 期
// 且不点名 host）。
//
// 用法：
//
//	client, err := redisx.NewClientFromConfig(ctx, redisx.RedisConfig{
//	    Host: cfg.Redis.Host, Port: cfg.Redis.Port,
//	    Password: cfg.Redis.Password, DB: cfg.Redis.DB,
//	})
func NewClientFromConfig(ctx context.Context, cfg RedisConfig) (*Client, error) {
	ctx = contextx.OrBackground(ctx)
	mode, err := cfg.normalize()
	if err != nil {
		return nil, err
	}
	if mode == ModeSentinel {
		return newSentinelClient(ctx, cfg)
	}
	if mode == ModeMasterSlave {
		// 主从的返回形态是 (master, replicas) 双值——单值 Client 表达不了
		// 读写分拆语义，fail-loud 指向新构造，不静默只连主库。
		return nil, pkgerrors.New("redisx: mode=masterslave requires NewMasterReplicaFromConfig (single *Client cannot express read/write split)")
	}
	if cfg.Host == "" {
		return nil, pkgerrors.New("redisx: redis host is empty (config key redis.host)")
	}
	if cfg.Port < 1 || cfg.Port > 65535 {
		return nil, pkgerrors.Newf("redisx: redis port %d out of range 1..65535 (config key redis.port)", cfg.Port)
	}
	addr := net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	opt := &redis.UniversalOptions{
		Addrs:    []string{addr},
		Password: cfg.Password,
		DB:       cfg.DB,
	}
	cfg.Tuning.applyTuning(opt)
	client, err := NewClient(opt)
	if err != nil {
		return nil, err
	}
	if err := pingOrCleanup(ctx, client); err != nil {
		return nil, err
	}
	return client, nil
}

// pingOrCleanup 连通性探测：Ping 失败时回收已创建的 client（连接池已拨号），
// 并把回收失败一并上抛（#149）。
//
// 契约（本仓错误处理硬规则：所有 error 禁止 `_` 忽略）：连接池已拨号而 Ping
// 失败，恰是**唯一一次**能观测到连接回收失败（半开连接、fd 回收失败）的时机，
// 回收错误不得静默丢弃——与 Ping 错误经 errors.Join 聚合上抛（两侧各自 %w
// 包装，errors.Is/As 判定口径不变）；回收成功时返回口径与历史一致（仅 Ping
// 错误）。回收走 Client.Close(ctx) 幂等单源（#148），不绕过 sync.Once。
func pingOrCleanup(ctx context.Context, client *Client) error {
	if err := client.Ping(ctx).Err(); err != nil {
		if cerr := client.Close(ctx); cerr != nil {
			return errors.Join(
				pkgerrors.Wrapf(err, "redis ping failed"),
				pkgerrors.Wrapf(cerr, "redis close failed"),
			)
		}
		return pkgerrors.Wrapf(err, "redis ping failed")
	}
	return nil
}

// newSentinelClient 哨兵模式构造：MasterName + SentinelAddrs 交给 go-redis
// 的 NewUniversalClient（内部自动选 FailoverClient，原生主从切换），DB/
// Password 沿用统一连接语义，构造后 Ping 探活（失败回收，#149 口径）。
//
// 校验（构造期 fail-fast，#217 同律）：MasterName 为空、SentinelAddrs 缺失
// 直接报错且点名配置键（redis.masterName / redis.sentinelAddrs）——漏配
// 哨兵地址会让 FailoverClient 在连接期才报错且不点名。
func newSentinelClient(ctx context.Context, cfg RedisConfig) (*Client, error) {
	if strings.TrimSpace(cfg.MasterName) == "" {
		return nil, pkgerrors.New("redisx: sentinel masterName is empty (config key redis.masterName)")
	}
	if len(cfg.SentinelAddrs) == 0 {
		return nil, pkgerrors.New("redisx: sentinelAddrs is empty (config key redis.sentinelAddrs)——哨兵模式至少需要 1 个哨兵节点")
	}
	for i, a := range cfg.SentinelAddrs {
		if strings.TrimSpace(a) == "" {
			return nil, pkgerrors.Newf("redisx: sentinelAddrs[%d] is empty", i)
		}
	}
	opt := &redis.UniversalOptions{
		MasterName: cfg.MasterName,
		Addrs:      cfg.SentinelAddrs,
		DB:         cfg.DB,
		Password:   cfg.Password,
	}
	cfg.Tuning.applyTuning(opt)
	client, err := NewClient(opt)
	if err != nil {
		return nil, err
	}
	if err := pingOrCleanup(ctx, client); err != nil {
		return nil, err
	}
	return client, nil
}
