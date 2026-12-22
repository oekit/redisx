package redisx

import (
	"context"

	"github.com/redis/go-redis/v9"

	"github.com/oekit/pkg/contextx"
)

// ==================== Sorted Set 操作 ====================

// ZAdd 向有序集合添加一个或多个成员。
func (c *Client) ZAdd(ctx context.Context, key string, members ...redis.Z) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return c.client.ZAdd(ctx, c.convertKey(key), members...)
}

// ZRange 获取有序集合指定范围的成员。
func (c *Client) ZRange(ctx context.Context, key string, start, stop int64) *redis.StringSliceCmd {
	ctx = contextx.OrBackground(ctx)
	return c.client.ZRange(ctx, c.convertKey(key), start, stop)
}

// ZRangeWithScores 获取有序集合指定范围的成员（含分数）。
func (c *Client) ZRangeWithScores(ctx context.Context, key string, start, stop int64) *redis.ZSliceCmd {
	ctx = contextx.OrBackground(ctx)
	return c.client.ZRangeWithScores(ctx, c.convertKey(key), start, stop)
}

// ZRem 从有序集合移除一个或多个成员。
func (c *Client) ZRem(ctx context.Context, key string, members ...any) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return c.client.ZRem(ctx, c.convertKey(key), members...)
}

// ZCard 获取有序集合的成员数。
func (c *Client) ZCard(ctx context.Context, key string) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return c.client.ZCard(ctx, c.convertKey(key))
}

// ==================== Pipeline ====================

// Pipeline 创建管道代理（批量发送命令，减少网络往返）。
//
// 与单发命令同口径：管道上排队的命令同样经 convertKey 应用 key 前缀。
// 此前直接返回裸 redis.Pipeliner，管道命令绕过前缀——配了前缀的部署里
// 同一逻辑键在「管道」与「单发」落到不同物理键，静默分叉（redisx#79）。
// 覆盖面与裸管道逃生舱见 Pipeline 类型文档。
func (c *Client) Pipeline() *Pipeline {
	return &Pipeline{client: c, pipe: c.client.Pipeline()}
}

// TxPipeline 创建事务管道（MULTI/EXEC），键转换口径与 Pipeline 相同。
func (c *Client) TxPipeline() *Pipeline {
	return &Pipeline{client: c, pipe: c.client.TxPipeline()}
}

// ==================== Pub/Sub ====================

// Subscribe 订阅一个或多个频道。
func (c *Client) Subscribe(ctx context.Context, channels ...string) *redis.PubSub {
	ctx = contextx.OrBackground(ctx)
	return c.client.Subscribe(ctx, c.convertKeys(channels)...)
}

// Publish 向频道发布消息。
func (c *Client) Publish(ctx context.Context, channel string, message any) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return c.client.Publish(ctx, c.convertKey(channel), message)
}

// ==================== Lua 脚本 ====================

// Eval 执行 Lua 脚本。
//
// 多键脚本与分片客户端：*redis.ClusterClient 下 KEYS 必须同 slot（跨 slot
// 服务端会报 CROSSSLOT）；*redis.Ring 下脚本只落首键分片，其余分片上的
// KEYS 读到空值（零错误、静默半真）。跨 slot/分片时在发命令前拒绝，返回的
// *redis.Cmd 携带 [ErrCrossSlotKeys]；同 slot/同分片（如共享非空 hash-tag
// {app}:u1/{app}:u2）与单机/哨兵/主从照常执行。
func (c *Client) Eval(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	ctx = contextx.OrBackground(ctx)
	fullKeys, err := c.convertKeysForShardedCommand("Eval", keys)
	if err != nil {
		return rejectedCmd(ctx, err)
	}
	return c.client.Eval(ctx, script, fullKeys, args...)
}

// EvalSha 通过 SHA1 执行已缓存的 Lua 脚本。多键键集的分片立约与 [Client.Eval] 相同。
func (c *Client) EvalSha(ctx context.Context, sha1 string, keys []string, args ...any) *redis.Cmd {
	ctx = contextx.OrBackground(ctx)
	fullKeys, err := c.convertKeysForShardedCommand("EvalSha", keys)
	if err != nil {
		return rejectedCmd(ctx, err)
	}
	return c.client.EvalSha(ctx, sha1, fullKeys, args...)
}

// EvalRO 执行只读 Lua 脚本。多键键集的分片立约与 [Client.Eval] 相同。
func (c *Client) EvalRO(ctx context.Context, script string, keys []string, args ...any) *redis.Cmd {
	ctx = contextx.OrBackground(ctx)
	fullKeys, err := c.convertKeysForShardedCommand("EvalRO", keys)
	if err != nil {
		return rejectedCmd(ctx, err)
	}
	return c.client.EvalRO(ctx, script, fullKeys, args...)
}

// EvalShaRO 通过 SHA1 执行已缓存的只读 Lua 脚本。多键键集的分片立约与 [Client.Eval] 相同。
func (c *Client) EvalShaRO(ctx context.Context, sha1 string, keys []string, args ...any) *redis.Cmd {
	ctx = contextx.OrBackground(ctx)
	fullKeys, err := c.convertKeysForShardedCommand("EvalShaRO", keys)
	if err != nil {
		return rejectedCmd(ctx, err)
	}
	return c.client.EvalShaRO(ctx, sha1, fullKeys, args...)
}

// ScriptExists 检查脚本是否已缓存。
func (c *Client) ScriptExists(ctx context.Context, hashes ...string) *redis.BoolSliceCmd {
	ctx = contextx.OrBackground(ctx)
	return c.client.ScriptExists(ctx, hashes...)
}

// ScriptLoad 将脚本加载到脚本缓存。
func (c *Client) ScriptLoad(ctx context.Context, script string) *redis.StringCmd {
	ctx = contextx.OrBackground(ctx)
	return c.client.ScriptLoad(ctx, script)
}
