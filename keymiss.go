package redisx

import (
	"context"
	"errors"

	"github.com/redis/go-redis/v9"
)

// IsNil 报告 err 是否为 Redis 的 key miss（go-redis 的 redis.Nil，#375）。
//
// 委托 errors.Is：业务侧用 fmt.Errorf("...: %w", err) 等包装后依然穿透，
// 无需为判定 key miss 直接 import go-redis。
//
// 语义边界：**只**认 Nil——超时、连接错误、服务端错误一律返回 false，
// 调用方应把 false 按真实故障上抛（熔断器可正常识别失败）。
func IsNil(err error) bool {
	return errors.Is(err, redis.Nil)
}

// GetString 获取 key 的字符串值，并把 key miss 归一为 found=false、err=nil（#375）。
//
// 与 [Client.Get] 的差异仅在错误归一：key 不存在时 Get 返回 redis.Nil，
// 本方法返回 ("", false, nil)——**仅**服务端返回 Nil 时如此。超时、连接
// 错误、服务端错误原样透传（不包装、不吞、不改写），熔断器等故障判定可
// 直接识别。key 前缀（convertKey）、超时与连接语义与 Get 完全一致（同一
// 底层调用）。
//
// 热路径用法：
//
//	value, found, err := c.GetString(ctx, "user:123")
//	switch {
//	case err != nil:
//	    return err // 真实故障：计数/熔断
//	case !found:
//	    // key miss：按业务缺省处理，不是故障
//	default:
//	    _ = value // 命中
//	}
func (c *Client) GetString(ctx context.Context, key string) (value string, found bool, err error) {
	value, err = c.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return value, true, nil
}

// HGetString 获取 hash 中指定字段的字符串值，并把 key/field miss 归一为
// found=false、err=nil（#375）。
//
// 语义与 [Client.GetString] 同口径：仅服务端返回 Nil 时 (false, nil)，
// 超时、连接错误、服务端错误原样透传；key 前缀（convertKey）、超时与
// 连接语义与 [Client.HGet] 完全一致。
func (c *Client) HGetString(ctx context.Context, key, field string) (value string, found bool, err error) {
	value, err = c.HGet(ctx, key, field).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return value, true, nil
}
