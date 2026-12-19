package kv

import (
	"context"
	"errors"
	"time"

	"github.com/oekit/redisx"
)

// ErrWrongType 表示对 string key 执行散列读、或对 hash key 执行 string 读
// ——与 redis 的 WRONGTYPE 同语义（#377）。本地后端返回本哨兵；Redis 后端
// 返回 go-redis 的 WRONGTYPE（后端各自值，调用方以 err != nil 判定即可）。
var ErrWrongType = errors.New("kv: wrong type for this operation")

// Store 是后端中立的 KV 门面接口（#377）：string 与 hash 两族、读删写六个
// 操作，三态契约与 [redisx.Client.GetString] / [redisx.Client.HGetString]
// 同型——key miss 归一 ("" , false, nil)，真实故障原样上抛。
//
// 实现约定（两个内置后端都遵守，契约测试逐条钉住）：
//   - [Store.SetString] 的 ttl<=0 表示永久键（不过期），对齐 redisx.Set
//     的 #216 口径；
//   - TTL 按 key 计：string 与 hash 同一个 key 空间，整 key 过期连带全部
//     散列字段；
//   - 同一 key 上 string / hash 互斥（redis WRONGTYPE 语义，[ErrWrongType]）；
//   - 删除不存在的 key 不是错误，返回实际删除条数。
//
// 本接口只收口语义层；Pipeline / Lua / 发布订阅等 Redis 特有能力不在
// 门面范围，需要时直接用 redisx.Client。
type Store interface {
	// GetString 读 string key。key miss ⇒ ("", false, nil)。
	GetString(ctx context.Context, key string) (value string, found bool, err error)

	// SetString 写 string key。ttl<=0 ⇒ 永久键；同 key 覆盖旧值并重置 TTL。
	SetString(ctx context.Context, key, value string, ttl time.Duration) error

	// Del 批量删除 key，返回实际删除条数。已过期的 key 视为不存在
	// （redis 的惰性过期语义：DEL 命中已过期 key 计 0 并顺手回收）。
	Del(ctx context.Context, keys ...string) (int64, error)

	// HGetString 读 hash key 的单字段。key 或 field miss ⇒ ("", false, nil)。
	HGetString(ctx context.Context, key, field string) (value string, found bool, err error)

	// HSet 写 hash key 的单字段。key 不存在则创建；对 string key 调用
	// 返回 ErrWrongType。
	HSet(ctx context.Context, key, field, value string) error

	// HDel 删除 hash key 的指定字段，返回实际删除的字段数；字段全部删光
	// 或 key 本就不存在时 key 随之消失（redis 语义）。
	HDel(ctx context.Context, key string, fields ...string) (int64, error)

	// Expire 给 key 设 TTL（覆盖旧 TTL），返回 key 是否存在且未过期——
	// redis EXPIRE 口径：key 不存在（或已过期）⇒ false 不设置。散列 TTL
	// 就走这里：HSet 本身不设 TTL（redis 口径），ttl<=0 ⇒ 立即过期删除。
	Expire(ctx context.Context, key string, ttl time.Duration) (bool, error)
}

// RedisStore 是 [Store] 的 Redis 后端：委托 [redisx.Client] 的三态助手与
// 同名命令，key 前缀 / 超时 / 集群语义与直连 redisx 完全一致（同一底层
// 调用，无额外包装层）。用 [NewRedisStore] 构造。
type RedisStore struct {
	cli *redisx.Client
}

// 编译期钉住：RedisStore 实现 Store。
var _ Store = (*RedisStore)(nil)

// NewRedisStore 用 redisx 客户端构造 Redis 后端。cli 为 nil 时构造期
// fail-fast（nil 客户端的每次调用都会 panic，不在运行时埋雷）。
func NewRedisStore(cli *redisx.Client) (*RedisStore, error) {
	if cli == nil {
		return nil, errors.New("kv: redis client is nil")
	}
	return &RedisStore{cli: cli}, nil
}

// GetString 读 string key（委托 redisx.GetString：key miss 归一三态）。
func (s *RedisStore) GetString(ctx context.Context, key string) (string, bool, error) {
	return s.cli.GetString(ctx, key)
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
	return s.cli.HGetString(ctx, key, field)
}

// HSet 写 hash 单字段（委托 redisx.HSet；redis 语义：新值覆盖旧值）。
func (s *RedisStore) HSet(ctx context.Context, key, field, value string) error {
	return s.cli.HSet(ctx, key, field, value).Err()
}

// HDel 删除 hash 字段（委托 redisx.HDel，返回实际删除字段数）。
func (s *RedisStore) HDel(ctx context.Context, key string, fields ...string) (int64, error) {
	return s.cli.HDel(ctx, key, fields...).Result()
}

// Expire 实现 [Store.Expire]（委托 redisx.Expire，redis EXPIRE 口径）。
func (s *RedisStore) Expire(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	return s.cli.Expire(ctx, key, ttl).Result()
}
