// Package kv 是 github.com/oekit/pkg/kv.Store 的 **Redis 后端适配器**
// （#384，对齐 redisx/cache = pkg/cache 适配器先例）：中立面（Store 接口
// / ErrWrongType 哨兵 / LocalStore 进程内后端 / kvtest 契约套件）住
// pkg/kv，本包只提供 Redis 一侧的实现——委托 redisx 根包的三态助手与
// 同名命令，key 前缀 / 超时 / 集群语义与直连 redisx 完全一致（同一底层
// 调用，无额外包装层）。
//
// 类型冲突归一：go-redis 的 WRONGTYPE 错误在边界处归一为
// pkgkv.ErrWrongType（errors.Is 跨后端一致——本地后端原生返回该哨兵，
// 本适配器把 redis 形态翻译过来），其余错误原样透传。判定走 go-redis
// 类型化助手 redis.HasErrorPrefix（errors.As 认 redis.Error，支持 %w 包装，
// 并容忍 KVRocks 的 "ERR " 前缀），不再对 err.Error() 做裸字符串前缀匹配。
//
// 用法（单机/分布式按部署形态二选一，业务代码零改动）：
//
//	import pkgkv "github.com/oekit/pkg/kv"
//	import "github.com/oekit/redisx/kv"
//
//	var store pkgkv.Store
//	if singleMachine {
//	    store = pkgkv.NewLocalStore()
//	} else {
//	    store, _ = kv.NewRedisStore(redisxClient)
//	}
//
// 生命周期: Experimental
package kv

import (
	"context"
	"errors"
	"time"

	pkgkv "github.com/oekit/pkg/kv"
	"github.com/oekit/redisx"
	"github.com/redis/go-redis/v9"
)

// RedisStore 是 [pkgkv.Store] 的 Redis 后端。用 [NewRedisStore] 构造。
type RedisStore struct {
	cli *redisx.Client
}

// 编译期钉住：RedisStore 实现 pkgkv.Store。
var _ pkgkv.Store = (*RedisStore)(nil)

// NewRedisStore 用 redisx 客户端构造 Redis 后端。cli 为 nil 时构造期
// fail-fast（nil 客户端的每次调用都会 panic，不在运行时埋雷）。
func NewRedisStore(cli *redisx.Client) (*RedisStore, error) {
	if cli == nil {
		return nil, errors.New("kv: redis client is nil")
	}
	return &RedisStore{cli: cli}, nil
}

// isWrongType 报告 err 是否为 Redis 服务端 WRONGTYPE 回复。
//
// 单源走 go-redis 的 redis.HasErrorPrefix：先 errors.As 命中 redis.Error
// 接口（%w 包装链透明），再比对前缀（并剥掉 KVRocks 追加的 "ERR "）——
// 比裸 strings.HasPrefix(err.Error(), "WRONGTYPE") 更稳：包装错误的外层
// 文案不会导致漏判，非 Redis 类型的普通错误也不会因文案巧合被误判。
func isWrongType(err error) bool {
	return redis.HasErrorPrefix(err, "WRONGTYPE")
}

// wrapTypeErr 把 redis 的 WRONGTYPE 归一为 pkgkv.ErrWrongType（契约哨兵
// 跨后端一致），其余错误原样返回。
func wrapTypeErr(err error) error {
	if isWrongType(err) {
		return pkgkv.ErrWrongType
	}
	return err
}

// GetString 读 string key（委托 redisx.GetString：key miss 归一三态；
// string key 上的散列读误用会归一为 pkgkv.ErrWrongType）。
func (s *RedisStore) GetString(ctx context.Context, key string) (string, bool, error) {
	v, found, err := s.cli.GetString(ctx, key)
	return v, found, wrapTypeErr(err)
}

// SetString 写 string key（委托 redisx.Set；ttl<=0 ⇒ 永久键，#216 口径）。
func (s *RedisStore) SetString(ctx context.Context, key, value string, ttl time.Duration) error {
	return s.cli.Set(ctx, key, value, ttl).Err()
}

// Del 批量删除 key（委托 redisx.Del，返回实际删除条数）。
func (s *RedisStore) Del(ctx context.Context, keys ...string) (int64, error) {
	return s.cli.Del(ctx, keys...).Result()
}

// HGetString 读 hash 单字段（委托 redisx.HGetString）。
func (s *RedisStore) HGetString(ctx context.Context, key, field string) (string, bool, error) {
	v, found, err := s.cli.HGetString(ctx, key, field)
	return v, found, wrapTypeErr(err)
}

// HSet 写 hash 单字段（委托 redisx.HSet；redis 语义：新值覆盖旧值）。
func (s *RedisStore) HSet(ctx context.Context, key, field, value string) error {
	return wrapTypeErr(s.cli.HSet(ctx, key, field, value).Err())
}

// HDel 删除 hash 字段（委托 redisx.HDel，返回实际删除字段数）。
func (s *RedisStore) HDel(ctx context.Context, key string, fields ...string) (int64, error) {
	n, err := s.cli.HDel(ctx, key, fields...).Result()
	return n, wrapTypeErr(err)
}

// Expire 设 key TTL（委托 redisx.Expire，redis EXPIRE 口径）。
func (s *RedisStore) Expire(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	return s.cli.Expire(ctx, key, ttl).Result()
}
