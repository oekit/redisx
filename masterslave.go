package redisx

import (
	"context"
	"errors"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"

	pkgerrors "github.com/oekit/pkg/errors"

	"github.com/oekit/pkg/contextx"
	"github.com/redis/go-redis/v9"
)

// NewMasterReplicaFromConfig 从配置创建主从（无哨兵）拓扑的客户端组
// （#387）：返回主库客户端（读写）与从库客户端组（只读）。
//
// 地址语义：
//   - 主库 = cfg.Host/Port（与单节点同键，yaml 结构零新增）；
//   - 从库 = cfg.ReplicaAddrs（host:port 逐个列出，≥1 个）。
//
// 校验（构造期 fail-fast，#217 同律）：主库 Host/Port 缺失或越界、
// ReplicaAddrs 缺失或含空项、任一地址非法——全部在拨号前拒绝。
//
// 探活（#149 口径）：主库与每个从库各自 Ping；任一失败回收**全部**已
// 创建客户端（连接可能已拨号），回收错误与 Ping 错误经 errors.Join 聚合
// 上抛。从库探活失败即整体失败——主从模式下从库是读路径的承诺，缺从库
// 的「主从」名不副实。
//
// 读写分拆语义：本构造只负责初始化，不把 40+ 命令方法按读写分类重写
// （redis.UniversalClient 的读写分类面易错且 go-redis 对无哨兵主从的
// 官方答案是 Sentinel 或 Cluster——没有原生读写分拆，自己分 = 重造轮子
// 且易错）。读选择用 [ReplicaPicker] 原语：轮询从库、无从库回落主库，
// 业务按命令语义自选读写端。
func NewMasterReplicaFromConfig(ctx context.Context, cfg RedisConfig) (*Client, []*Client, error) {
	ctx = contextx.OrBackground(ctx)
	mode, err := cfg.normalize()
	if err != nil {
		return nil, nil, err
	}
	if mode != ModeMasterSlave {
		return nil, nil, pkgerrors.Newf("redisx: NewMasterReplicaFromConfig requires mode=masterslave, got %q (config key redis.mode)", string(mode))
	}
	if cfg.Host == "" {
		return nil, nil, pkgerrors.New("redisx: redis master host is empty (config key redis.host)")
	}
	if cfg.Port < 1 || cfg.Port > 65535 {
		return nil, nil, pkgerrors.Newf("redisx: redis port %d out of range 1..65535 (config key redis.port)", cfg.Port)
	}
	if len(cfg.ReplicaAddrs) == 0 {
		return nil, nil, pkgerrors.New("redisx: replicaAddrs is empty (config key redis.replicaAddrs)——主从模式至少需要 1 个从库；单节点请用 mode=single")
	}
	masterAddr := net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))

	// 建主库 + 逐个从库；任一步失败回收全部已建客户端（回收错误经
	// errors.Join 聚合进失败链，#149 纪律）。
	built := make([]*Client, 0, 1+len(cfg.ReplicaAddrs))
	fail := func(err error) (*Client, []*Client, error) {
		var cerrs []error
		for _, c := range built {
			if cerr := c.Close(ctx); cerr != nil {
				cerrs = append(cerrs, pkgerrors.Wrapf(cerr, "redis close failed"))
			}
		}
		if len(cerrs) > 0 {
			err = errors.Join(append([]error{err}, cerrs...)...)
		}
		return nil, nil, err
	}

	masterOpt := &redis.UniversalOptions{
		Addrs:    []string{masterAddr},
		DB:       cfg.DB,
		Password: cfg.Password,
	}
	cfg.Tuning.applyTuning(masterOpt)
	master, err := NewClient(masterOpt)
	if err != nil {
		return fail(err)
	}
	built = append(built, master)

	replicas := make([]*Client, 0, len(cfg.ReplicaAddrs))
	for i, ra := range cfg.ReplicaAddrs {
		ra = strings.TrimSpace(ra)
		if ra == "" {
			return fail(pkgerrors.Newf("redisx: replicaAddrs[%d] is empty", i))
		}
		if _, _, serr := net.SplitHostPort(ra); serr != nil {
			return fail(pkgerrors.Wrapf(serr, "redisx: replicaAddrs[%d] %q 不是 host:port 形态", i, ra))
		}
		replicaOpt := &redis.UniversalOptions{
			Addrs:    []string{ra},
			DB:       cfg.DB,
			Password: cfg.Password,
		}
		cfg.Tuning.applyTuning(replicaOpt)
		rc, cerr := NewClient(replicaOpt)
		if cerr != nil {
			return fail(cerr)
		}
		built = append(built, rc)
		replicas = append(replicas, rc)
	}

	// 探活：主库 + 全部从库逐个 Ping，失败聚合并回收全部。
	var pingErrs []error
	for i, c := range built {
		if perr := c.Ping(ctx).Err(); perr != nil {
			pingErrs = append(pingErrs, pkgerrors.Wrapf(perr, "redis ping failed (client %d/%d)", i+1, len(built)))
		}
	}
	if len(pingErrs) > 0 {
		return fail(pkgerrors.Wrapf(errors.Join(pingErrs...), "redis master-replica probe failed"))
	}
	return master, replicas, nil
}

// ReplicaPicker 是从库读选择原语（#387）：Round-Robin 轮询从库组；从库
// 组为空时回落主库（单主降级形态）。并发安全（原子计数）。
//
// 语义边界（godoc 明示）：只做「下一个从库」的选择，不含健康检查——
// 从库故障时的重试/熔断由调用方的故障判定层（如熔断器 + #375 key miss
// 归一）负责；这是与哨兵模式（go-redis 原生 FailoverClient 内建切换）
// 的有意差异：哨兵的切换是「谁当主库」，本原语的轮询是「读打到哪里」，
// 两者互补不重复。
type ReplicaPicker struct {
	replicas []*Client // 只读（构造后不再变更，无需锁）
	master   *Client
	counter  atomic.Uint64
}

// NewReplicaPicker 构造读选择器。replicas 为空时 Next 恒返回 master
// （单主降级）；两者皆空构造期拒绝。
//
// 从库切片构造期校验与快照（#418）：任一元素为 nil 时构造期显式报错
// （Next 的「恒非 nil」承诺不能靠调用方不传 nil 维持）；合法切片经
// slices.Clone 拿独立只读快照，调用方后续改写原切片不影响选择器，也不与
// 并发 Next 构成数据竞争。
func NewReplicaPicker(master *Client, replicas []*Client) (*ReplicaPicker, error) {
	if master == nil && len(replicas) == 0 {
		return nil, pkgerrors.New("redisx: replica picker requires a master or at least one replica")
	}
	for i, r := range replicas {
		if r == nil {
			return nil, pkgerrors.Newf("redisx: replica picker rejects nil replica at index %d", i)
		}
	}
	return &ReplicaPicker{master: master, replicas: slices.Clone(replicas)}, nil
}

// Next 返回本轮读请求应使用的客户端：轮询从库；从库组为空回落主库。
// 恒非 nil（构造期已保证 master/replicas 至少一个非空）。
func (p *ReplicaPicker) Next() *Client {
	if len(p.replicas) == 0 {
		return p.master
	}
	idx := p.counter.Add(1) - 1
	return p.replicas[idx%uint64(len(p.replicas))]
}
