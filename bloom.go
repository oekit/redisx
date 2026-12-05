package redisx

import (
	"context"

	"github.com/oekit/pkg/errors"

	"github.com/oekit/pkg/contextx"
)

// BloomFilter 是基于 RedisBloom 的布隆过滤器封装。
// 需要 Redis 服务器安装 RedisBloom 模块。
type BloomFilter struct {
	client *Client
	key    string
}

// NewBloomFilter 创建布隆过滤器。
// 如果 key 不存在，会自动创建。
//
// ⚠️ key 已存在时**复用既有过滤器**：errorRate 与 capacity 以既有实例为准，
// 本次传入的参数不生效（Redis 的 BF.RESERVE 对已存在的 key 不覆盖）。
// 需要按新参数重建，请先 DEL 该 key。
//
// 构造期参数校验（审计 E7）：capacity 必须 > 0、errorRate 必须在开区间
// (0,1) 内、key 必须非空，否则返回 error 且不发起任何 Redis 命令（与
// NewClient(nil) 的构造期 fail-fast 同口径）。参数非法时若放任下发，
// BF.RESERVE 的报错文案取决于 RedisBloom 版本/代理，调用方很难把「参数
// 写错」与「模块缺失/连接故障」区分开，错误点也会远离真正的配置缺陷。
//
// key 非空的额外理由：本包会把它拼成最终键（非空 Prefix 时为
// "prefix:"+key）。空 key + 非空 Prefix 会落到所有调用方共享的 "prefix:"
// 裸键上——不同业务看似各建各的过滤器，实际读写同一只，参数与容量互相
// 污染且无法从调用侧察觉。key 为空属编程错误，构造期拒绝而不是静默共用。
//
// 「已存在」的判定**不做错误文本匹配**（#112）：任何含 "exists" 的错误消息
// （连接/代理/集群客户端的错误文案恰好带该词）此前都会被误判成「已存在，复用」，
// 后续 BF.ADD 打在不存在的过滤器上必然失败且错误点远离根因。RESERVE 报错后
// 改用 BF.INFO 探测区分——过滤器确实存在时 INFO 必成功（与 RedisBloom 各版本
// 的措辞无关，miniredis 与真实 Redis 通吃）；INFO 也失败则 RESERVE 的失败另有
// 原因（连接故障/模块缺失等），原始错误上抛不吞。
//
// 参数:
//   - ctx: 上下文（支持超时/取消）
//   - key: 布隆过滤器的 key 名（必须非空）
//   - errorRate: 误判率（如 0.01 表示 1%），必须在 (0,1) 内；key 已存在时不生效
//   - capacity: 预计元素数量（必须 > 0）；key 已存在时不生效
func (c *Client) NewBloomFilter(ctx context.Context, key string, errorRate float64, capacity int64) (*BloomFilter, error) {
	ctx = contextx.OrBackground(ctx)
	if key == "" {
		return nil, errors.New("redisx: bloom filter key must not be empty (empty key with a non-empty prefix collapses every caller onto the shared \"prefix:\" key)")
	}
	if capacity <= 0 {
		return nil, errors.Newf("redisx: bloom filter capacity must be positive (got %d)", capacity)
	}
	// 取反写法同时拒绝 NaN（NaN 与任何值比较均为 false）与 Inf。
	if !(errorRate > 0 && errorRate < 1) {
		return nil, errors.Newf("redisx: bloom filter errorRate must be in (0,1) (got %v)", errorRate)
	}

	bf := &BloomFilter{
		client: c,
		key:    key,
	}

	// 尝试创建布隆过滤器；报错时经 BF.INFO 探测区分「已存在」与「真失败」（#112）
	err := c.client.Do(ctx, "BF.RESERVE", c.convertKey(key), errorRate, capacity).Err()
	if err != nil {
		if infoErr := c.client.Do(ctx, "BF.INFO", c.convertKey(key)).Err(); infoErr != nil {
			return nil, errors.Wrapf(err, "create bloom filter")
		}
		// INFO 成功 ⇒ 过滤器确实已存在：复用既有实例（参数以既有为准，见 godoc）
	}

	return bf, nil
}

// Add 向布隆过滤器添加元素。
// 返回 true 表示元素可能是新添加的，false 表示元素已存在。
func (bf *BloomFilter) Add(ctx context.Context, item string) (bool, error) {
	ctx = contextx.OrBackground(ctx)
	return bf.client.client.Do(ctx, "BF.ADD", bf.client.convertKey(bf.key), item).Bool()
}

// Exists 检查元素是否可能存在。
// 返回 true 表示元素可能存在（有误判率），false 表示元素一定不存在。
func (bf *BloomFilter) Exists(ctx context.Context, item string) (bool, error) {
	ctx = contextx.OrBackground(ctx)
	return bf.client.client.Do(ctx, "BF.EXISTS", bf.client.convertKey(bf.key), item).Bool()
}

// MAdd 批量添加元素。
// 返回每个元素的结果：true 表示新添加，false 表示已存在。
func (bf *BloomFilter) MAdd(ctx context.Context, items ...string) ([]bool, error) {
	ctx = contextx.OrBackground(ctx)
	return bf.mDo(ctx, "BF.MADD", items...)
}

// MExists 批量检查元素是否存在。
func (bf *BloomFilter) MExists(ctx context.Context, items ...string) ([]bool, error) {
	ctx = contextx.OrBackground(ctx)
	return bf.mDo(ctx, "BF.MEXISTS", items...)
}

// mDo 是 MAdd/MExists 的共享实现（redisx#163）：两者除命令名外逐字相同
// （args 预分配 + 拼命令 + convertKey + Do + BoolSlice），收敛后模板只此
// 一份，两个导出方法各留一行。
func (bf *BloomFilter) mDo(ctx context.Context, cmd string, items ...string) ([]bool, error) {
	args := make([]any, 0, len(items)+2)
	args = append(args, cmd, bf.client.convertKey(bf.key))
	for _, item := range items {
		args = append(args, item)
	}

	resp := bf.client.client.Do(ctx, args...)
	if resp.Err() != nil {
		return nil, resp.Err()
	}

	results, err := resp.BoolSlice()
	if err != nil {
		return nil, err
	}
	return results, nil
}

// Info 获取布隆过滤器信息。
// BF.INFO 返回交替的 key-value 数组，本方法将其解析为 map。
func (bf *BloomFilter) Info(ctx context.Context) (map[string]any, error) {
	ctx = contextx.OrBackground(ctx)
	cmd := bf.client.client.Do(ctx, "BF.INFO", bf.client.convertKey(bf.key))
	if cmd.Err() != nil {
		return nil, cmd.Err()
	}

	val := cmd.Val()
	arr, ok := val.([]any)
	if !ok {
		return nil, errors.Newf("unexpected BF.INFO response type: %T", val)
	}

	info := make(map[string]any, len(arr)/2)
	for i := 0; i+1 < len(arr); i += 2 {
		key, ok := arr[i].(string)
		if !ok {
			continue
		}
		info[key] = arr[i+1]
	}
	return info, nil
}
