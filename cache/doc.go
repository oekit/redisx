// Package cache 提供基于 go-redis 的 Cache[T] 分布式缓存实现。
//
// 与根包内存实现（LocalCache）的关系：根包 data/cache 只保留接口
// （Cache/CacheAside/SourceFunc）与内存实现，本子包是 Redis 后端——
// import 根包不再传递编译依赖 go-redis。
//
//	import (
//		"github.com/oekit/pkg/cache"
//		rediscache "github.com/oekit/redisx/cache"
//	)
//
//	c := rediscache.NewRedisCache[User](rdb, rediscache.RedisConfig[User]{
//	    Prefix: "app:user:",
//	    TTL:    10 * time.Minute,
//	    Source: loadUserFromDB, // Cache-Aside 未命中回源
//	})
//	// c 满足 cache.Cache[User] / cache.CacheAside[User]
//
// 接口契约：RedisCache 对 data/cache 门面接口的满足由编译期断言固化
// （redis.go 顶部 var 块，int/string 双类型实例化）；跨实现一致的通用
// 缓存语义（miss 非 error、null marker 防穿透、Del 幂等、Refresh、并发
// 混合等）由 github.com/oekit/pkg/cache/cachetest 契约套件固化，本包
// contract_suite_test.go 接入（8 场景 × string/结构体双值类型）。
//
// 空值缓存语义（防穿透）见 RedisConfig.NullTTL 字段注释，与 LocalCache
// 保持一致：0 = 默认开启（1 分钟），负值 = 显式禁用。
//
// 日志：内部告警（回填失败/序列化失败等）缺省走实例私有的
// logx.Delegating("cache-redis")（懒解析进程级 logx.Default）；需要单独
// 收编进宿主日志体系（zap/slog/hlog）时经 RedisConfig.Logger 注入
// per-instance logger，不影响其它 logx 使用方（#120）。
//
// null 标记保留前缀契约：null 标记哨兵以 \x00 开头（见 redis.go
// nullValue），合法 JSON 序列化输出不会自然撞上该前缀。SetRaw 等原始
// 写入入口不得写入以 \x00 开头的值——精确等于哨兵的条目按 null marker
// 处理，其余 \x00 开头值不认作 null（走反序列化，默认 JSON 下报错）。
// v0.4.0 前哨兵为 "__NULL__"，可被 SetRaw 精确碰撞（已废弃）。
//
// 升级兼容（#258）：旧版本 Set(key, nil) 经内置 JSON 序列化写出字面
// "null"，旧读路径会把它还原成 &T{} 零值伪命中。当前版本在**使用内置
// 编解码器**时把精确 "null" 按 miss 处理——Get 返回 (nil, nil)、GetOrLoad
// 回源并覆盖、MGet 缺席；存量旧键首次读到时即自愈，无需升级前 flush。
// （2026-12-04 深度审计裁决保留：旧写侧 TTL=cfg.TTL 缺省 24h/SetWithTTL
// 任意值，滚动升级窗口未关闭，本兼容至少保留至 0.18/1.0。）
//
// 回填世代守卫（data#357，v0.17.0 审计修订 + v0.18.0 硬化）：GetOrLoad 在
// miss 时用**一次同 slot 双键 Lua 脚本**取「条目 + 世代键」的同一时刻快照
// （v0.18.0 P1-4：MGET 对非 string 键返回 nil，会把 WRONGTYPE 冲突当 miss
// 并 SET 覆盖；Lua GET 的脚本错误直接上抛，冲突键不覆盖），回填经 Lua
// 比对随机 token——Source 执行期间的写后失效不会被回填旧值穿越。世代键由
// genKey 推导为 gen:{<hash-tag>}:<fullKey>（条目键自带 tag）或
// gen:{<fullKey>}（无 tag）。
//
// Cluster slot 安全（v0.18.0 P1-1）：守卫脚本要求条目键与世代键同 slot。
// **可镜像**判据 = 条目键含非空 hash tag，或**不含 '}'**（只有不平衡 '{'
// 也可——末尾追加 '}' 后 tag 恰为全键字节）；满足者可保证 gen 键同 slot。
// **不可镜像**形态包括空键（""）与含 '}' 但无有效 tag：空 tag
// （"auth{}:u1"、"x{}{y}"）或游离 '}'（"a}b"）——任何包装都无法镜像。
// 分片形态（*redis.ClusterClient/*redis.Ring，经 internal/redisslot.IsSharded
// 判定）下这些键降级为**无守卫单键路径**：读走单 GET、回填直接 SET、写走
// 单键 SET、删走单键 DEL（DelBatch 逐键选择）——以上守卫/降级路径绝不发
// 跨 slot 多键命令（不再由服务端 CROSSSLOT 拒绝，也不会阻断读路径）；代价
// 是该键的「写后失效 vs 在途回源」守卫不生效，实例首次遇到时 Warn 一次
// 提示改 key 形态。单机/哨兵/主从不降级，语义与旧版一致。注意 IsSharded
// 识别的是 *redis.ClusterClient/*redis.Ring 本体；自封装的 UniversalClient
// 包装器不会被识别，分片部署请直接使用官方客户端类型。
//
// 世代 token 为随机十进制数字串（8 字节随机取低 56 位、|1 非零，≤17 位）：
// 既避免计数过期重置的「假相等」，又让滚动升级期旧写者（≤v0.16.x）的 INCR
// 成功 +1 而非运行期报错（新读者比对不等 ⇒ 安全方向）。**带 tag 的 Prefix
// 下新旧 gen 键名分叉仍是盲区**（旧 gen:{<fullKey>} vs 新
// gen:{<tag>}:<fullKey>），此类部署必须整批升级，不要长时间混跑。genTTL
// 为 1h（判据见 generation.go：裸 Source 应 <1h，装饰器路径被 pkg
// singleflight 30s 封住）。实现细节与升级说明见 generation.go。
// 生命周期: Stable
package cache
