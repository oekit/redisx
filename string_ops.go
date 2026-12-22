package redisx

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/oekit/pkg/contextx"
)

// ==================== String 操作 ====================

// Get 获取 key 的值。
func (c *Client) Get(ctx context.Context, key string) *redis.StringCmd {
	ctx = contextx.OrBackground(ctx)
	return c.client.Get(ctx, c.convertKey(key))
}

// Set 设置 key 的值。
//
// expiration 直通 go-redis 语义（redisx#216，此前零文档）：
//   - > 0：下发 EX/PX，键带过期时间；
//   - 0：**不下发过期参数 ⇒ 永久键（永不过期）**——漏传 TTL 变量的零值
//     会静默落成永久键，需要过期请显式传正值；
//   - -1（redis.KeepTTL）：KEEPTTL，覆盖值时保留原 TTL（新键则不设 TTL）；
//   - 其他负值：同 0（不下发过期参数，永久键）。
//
// 与 cache 包的口径不同（迁移时勿按那边的经验推断）：cache.RedisCache.Set
// 对 0 取 24h 缺省、SetWithTTL 对 <=0 直接报错（redisx#113）；本方法是
// go-redis 的直通封装，不做任何缺省改写。
func (c *Client) Set(ctx context.Context, key string, value any, expiration time.Duration) *redis.StatusCmd {
	ctx = contextx.OrBackground(ctx)
	return c.client.Set(ctx, c.convertKey(key), value, expiration)
}

// SetNX 仅当 key 不存在时设置。
func (c *Client) SetNX(ctx context.Context, key string, value any, expiration time.Duration) *redis.BoolCmd {
	ctx = contextx.OrBackground(ctx)
	return c.client.SetNX(ctx, c.convertKey(key), value, expiration)
}

// GetDel 原子返回 key 的值并删除该键（Redis GETDEL，要求 Redis >= 6.2）。
//
// 一次性凭据（OAuth state、授权 code、短信/图形验证码）的「恰好一次核销」
// 语义：GETDEL 单命令原子取删，并发下也只有一个调用方拿得到值——GET+DEL
// 两步在并发下会双核销。与其它单发命令同口径：convertKey 套 key 前缀，
// 超时/观测随底层客户端配置；key 不存在时返回 redis.Nil。
//
// 版本要求：Redis >= 6.2（GETDEL 命令）。v0.17.0 起不再提供 <6.2 的
// Lua 回退（GetDelCompat 已删除——矩阵内外零消费方，老版本请升级 Redis）。
func (c *Client) GetDel(ctx context.Context, key string) *redis.StringCmd {
	ctx = contextx.OrBackground(ctx)
	return c.client.GetDel(ctx, c.convertKey(key))
}

// ==================== Key 操作 ====================

// Del 删除一个或多个 key。
//
// 多键与分片客户端的立约见 [ErrCrossSlotKeys]：*redis.ClusterClient 下多键
// 必须同 slot、*redis.Ring 下必须同分片；违反时命令不发出，返回的
// *redis.IntCmd 携带 [ErrCrossSlotKeys]。同 slot/同分片（共享非空 hash-tag）
// 与单机/哨兵/主从照常执行。
func (c *Client) Del(ctx context.Context, keys ...string) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	fullKeys, err := c.convertKeysForShardedCommand("Del", keys)
	if err != nil {
		return rejectedIntCmd(ctx, err)
	}
	return c.client.Del(ctx, fullKeys...)
}

// Exists 检查 key 是否存在。
//
// 多键与分片客户端的立约与 [Client.Del] 同口径（见 [ErrCrossSlotKeys]）：
// 跨 slot/分片时命令不发出，返回的 *redis.IntCmd 携带 [ErrCrossSlotKeys]。
func (c *Client) Exists(ctx context.Context, keys ...string) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	fullKeys, err := c.convertKeysForShardedCommand("Exists", keys)
	if err != nil {
		return rejectedIntCmd(ctx, err)
	}
	return c.client.Exists(ctx, fullKeys...)
}

// Expire 设置 key 的过期时间。
func (c *Client) Expire(ctx context.Context, key string, expiration time.Duration) *redis.BoolCmd {
	ctx = contextx.OrBackground(ctx)
	return c.client.Expire(ctx, c.convertKey(key), expiration)
}

// ==================== 计数器操作 ====================

// Incr 将 key 的值加 1。
func (c *Client) Incr(ctx context.Context, key string) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return c.client.Incr(ctx, c.convertKey(key))
}

// IncrBy 将 key 的值增加指定增量。
func (c *Client) IncrBy(ctx context.Context, key string, value int64) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return c.client.IncrBy(ctx, c.convertKey(key), value)
}

// Decr 将 key 的值减 1。
func (c *Client) Decr(ctx context.Context, key string) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return c.client.Decr(ctx, c.convertKey(key))
}

// DecrBy 将 key 的值减少指定减量。
func (c *Client) DecrBy(ctx context.Context, key string, value int64) *redis.IntCmd {
	ctx = contextx.OrBackground(ctx)
	return c.client.DecrBy(ctx, c.convertKey(key), value)
}
