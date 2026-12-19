// Package redisx 提供 Redis 客户端封装。
//
// 所有 oekit 后端服务共享此包，统一封装：key 前缀管理。
// 零可观测性副作用：构造不注入任何 tracing；需要 OpenTelemetry span 时
// 用 github.com/oekit/tracing/redisotel 装饰器显式接入。
//
// # 核心特性
//
//   - key 前缀自动添加（prefix:key 格式）
//   - 支持 redis.UniversalClient（兼容单机、集群、哨兵模式）
//   - 提供 Client() 方法获取原生客户端（用于 distlock、tracing 接入等场景）
//   - Close(ctx) error 幂等关停（sync.Once；重复调用稳定返回同一结果）
//   - key miss 归一助手 IsNil/GetString/HGetString（#375）：found=false 且
//     err=nil 仅当服务端返回 Nil，超时/连接/服务端错误原样透传——业务判定
//     key miss 不再需要直接 import go-redis，热路径也不必绕 Pipeline
//
// # 快速接入
//
// 从地址创建：
//
//	client, err := redisx.NewClientFromAddr("localhost:6379", "", 0,
//	    redisx.WithPrefix("myservice"),
//	)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	defer client.Close(context.Background())
//
// 从配置创建（支持集群）：
//
//	opt := &redis.UniversalOptions{
//	    Addrs:    []string{"redis-1:6379", "redis-2:6379"},
//	    Password: "password",
//	    DB:       0,
//	}
//	client, err := redisx.NewClient(opt, redisx.WithPrefix("myservice"))
//
// # Key 前缀
//
// 所有操作的 key 会自动添加 "prefix:" 前缀：
//
//	client.Set(ctx, "user:123", value, 24*time.Hour)
//	// 实际存储的 key 为 "myservice:user:123"
//
// 注意 Set 的 expiration=0 是**永久键**（不下发过期参数，见 Client.Set），
// 需要过期请传正值——上面用正 TTL 就是这个原因。
//
// # Key 前缀矩阵（v0.18.0 审计汇总）
//
// 本仓各组件的「前缀」语义**不完全相同**（历史演进 + 不同层的关注点），
// 混用时按下表核对，不要假设「都像根包一样自动补冒号」：
//
//	组件                  前缀参数            最终键形态                  空值语义
//	根包 Client           WithPrefix          "prefix:key"                无前缀（key 原样）
//	Pipeline              同根包               "prefix:key"                Raw() 显式绕过前缀
//	BloomFilter           同根包               同根包                      同根包
//	cache.RedisCache      cfg.Prefix          Prefix + key（**裸拼**）    key 原样（分隔符自带）
//	distlock.Locker       WithPrefix          "prefix:key"                空串 → ":key"（保留冒号）
//	distlock.Lockout      config.KeyPrefix    "{prefix+key}"（+ ":lock"/":seq"） 空 → 缺省 "lockout:"
//	distlock.Semaphore    无（key 为完整键）   key 原样                    无命名空间
//	ratelimit.PeriodLimit keyPrefix           "prefix:key"                空 → key 原样
//	ratelimit.TokenLimiter keyPrefix          "{prefix}.tokens"           空 prefix 构造期 panic
//
// 两条实践纪律：
//   - distlock.Lockout 的 KeyPrefix 必须自带分隔符（`"zeus:"` 而非 `"zeus"`，
//     否则 "zeus"+"user:42" = "zeususer:42"）；Semaphore 的 key 是跨服务共享的
//     完整 Redis 键，务必带业务命名空间（如 `"quota:git-sync"`）。
//   - 同一业务键不要既走根包（自动前缀）又走 Client() 裸路径，键名会分裂。
//
// # 原生客户端
//
// 需要原生 redis.UniversalClient 时（如 distlock、cache、tracing 接入等包）：
//
//	locker := distlock.NewRedisLocker(client.Client(), distlock.WithPrefix("myservice"))
//	_ = redisotel.InstrumentTracing(client.Client()) // github.com/oekit/tracing/redisotel
//
// ⚠️ [Client] 返回的是**裸客户端**，绕过根包的 [ConvertKey] 前缀转换——用
// 它直接读写业务键时键名与 client.Set/Get 路径**不同形**（"key" vs
// "prefix:key"），两套键互不可见。它只供需要自行管理键名的组件（distlock
// 自带 WithPrefix、cache 自带 Prefix、tracing 装饰器）接入；业务代码请用
// 根包方法。
// 生命周期: Stable
package redisx
