package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/oekit/logx"
	"github.com/oekit/pkg/cache"
	"github.com/oekit/pkg/contextx"
	pkgerrors "github.com/oekit/pkg/errors"
	"github.com/oekit/redisx/internal/redisslot"
	ttlutil "github.com/oekit/redisx/internal/ttl"
	"github.com/redis/go-redis/v9"
)

// defaultNullTTL 是 NullTTL 未设置（0）时的空值缓存默认 TTL——单源引用
// cache.DefaultNullTTL（pkg 侧 2026-12-01 数据族审计条目 5 落地的导出单源；
// 2026-12-02 第七轮审计·数据族 条目 4a 收编）：此前 1min 常量双仓各持一份、
// 靠注释「保持一致」同步，任一侧调整即静默漂移。包内历史名保留为别名，
// 内部调用点不动。
const defaultNullTTL = cache.DefaultNullTTL

// defaultTTL 是 RedisConfig.TTL 未设置（0）时的缺省缓存 TTL。
const defaultTTL = 24 * time.Hour

// defaultMGetChunkSize 是 MGet 单批 MGET 的键数上限（#341）：裸 MGET 无
// 上限——一次发 5 万键会撑大单次请求/回复缓冲（Redis 协议单回复、慢键
// 长尾拖住整批），按固定批量切片循环、结果汇总，单批语义与整批一致。
const defaultMGetChunkSize = 500

// mgetChunkSize 是 MGet 生效的分批大小。包内 var 而非 const：测试可注入
// 更小值钉住分批次数（同 distlock.releaseTimeout 先例；生产恒等于
// defaultMGetChunkSize）。运行期按 <=0 回退缺省处理，不会死循环。
var mgetChunkSize = defaultMGetChunkSize

// RedisConfig 配置 Redis 缓存实例。
type RedisConfig[T any] struct {
	// Prefix key 前缀，如 "app:user:"。
	Prefix string

	// TTL 缓存过期时间。默认 24 小时。
	TTL time.Duration

	// Source 缓存未命中时的数据获取函数（Cache-Aside 模式）。
	// 返回 (nil, nil) 表示数据不存在（会缓存空值防穿透）。
	Source cache.SourceFunc[T]

	// Serializer 自定义序列化函数。默认使用 JSON。
	Serializer func(*T) ([]byte, error)

	// Deserializer 自定义反序列化函数。默认使用 JSON。
	Deserializer func([]byte, *T) error

	// NullTTL 空值缓存过期时间（防穿透）。
	//   - 0（未设置）：使用默认值 1 分钟；
	//   - 负值：显式禁用空值缓存（Source 返回 nil 时不写 null marker，
	//     下次 GetOrLoad 会重新调用 Source）；
	//   - 正值：按指定时长缓存 null marker。
	NullTTL time.Duration

	// Logger per-instance 日志注入（#120，与 oagentkit sqllease 的
	// WithLeaderLogger 同形态的构造期注入点）：回填失败/序列化失败等内部
	// 告警只进该 logger——宿主用 zap/slog/hlog 时无需动进程级
	// logx.SetDefault（那会同时改掉所有 logx 使用方的落点），即可单独
	// 收编本实例的日志。nil（未设置）时使用本实例私有的
	// logx.Delegating("cache-redis")——与历史包级缺省行为完全一致
	// （懒解析 logx.Default，宿主未 SetDefault 时落 stderr）。
	Logger logx.Logger
}

// RedisCache 是基于 Redis 的泛型缓存实现。
// 实现 Cache[T] 接口，当配置了 Source 时还实现 CacheAside[T] 接口。
type RedisCache[T any] struct {
	client  redis.UniversalClient
	cfg     RedisConfig[T]
	nullTTL time.Duration
	// defaultJSON 标记 Serializer/Deserializer 均为内置 JSON 实现（构造期
	// 判定；仅此路径承认 legacy "null" 的升级兼容语义，自定义编解码器
	// 自行定义字节语义）。
	defaultJSON bool

	// log 是 per-instance 日志（#120）：cfg.Logger 注入或缺省
	// logx.Delegating("cache-redis")，构造期定死、运行期只读。
	log logx.Logger

	// sharded 构造期判定 client 是否为分片形态（Cluster/Ring，经
	// redisslot.IsSharded）。仅分片形态才要求「条目键 + 世代键同 slot」，
	// 不可镜像键在此形态下降级为无守卫单键路径（v0.18.0 P1-1）。
	sharded bool

	// degradedWarn 保证「不可镜像键降级」每实例只 Warn 一次（sync.Once），
	// 避免每键/每请求刷屏。
	degradedWarn sync.Once

	// ringMGetWarn 保证「Ring 下 MGet 降级逐键 GET」每实例只 Warn 一次
	// （sync.Once，#341），避免每批/每请求刷屏。
	ringMGetWarn sync.Once
}

// 编译期接口契约：RedisCache 实现 data/cache 门面接口（泛型接口取具体
// 类型实例化断言，int/string 双类型覆盖）。接口语义（miss 非 error、
// null marker 防穿透、Del 幂等等）由 github.com/oekit/pkg/cache/cachetest
// 契约套件跨实现固化，本包 contract_suite_test.go 接入。
var (
	_ cache.Cache[int]         = (*RedisCache[int])(nil)
	_ cache.CacheAside[int]    = (*RedisCache[int])(nil)
	_ cache.CacheAside[string] = (*RedisCache[string])(nil)
)

// NewRedisCache 创建一个基于 Redis 的泛型缓存实例。
//
// cfg.TTL < 0 在构造期 panic（v0.17.0 深度审计 P2-2）：负 TTL 在旧实现里
// 语义分裂——Set 经 go-redis 把「>0 才下发 PX、KeepTTL(-1) 发 KEEPTTL、
// 其余」落成**永久键**（或 KEEPTTL），GetOrLoad 回填却把负毫秒传给
// `SET ... PX`，Redis 直接报 invalid expire time（回填失败只记日志）——同一
// 配置在两条写路径上一条静默永久、一条静默失效。TTL 的合法状态只有
// 「0=缺省 24h」与「正值=缓存时长」，负值是纯配置笔误（含 -1 被误当
// KeepTTL），没有需要保留的合法语义。NewRedisCache 无 error 返回，按
// ratelimit 构造器（tokenlimit/periodlimit/resilient 对非法配置 panic）的
// 仓内先例在构造期 fail-fast，而不是把错误推迟到每次写。
func NewRedisCache[T any](client redis.UniversalClient, cfg RedisConfig[T]) *RedisCache[T] {
	if cfg.TTL < 0 {
		panic(fmt.Sprintf("cache: TTL 不得为负（得到 %s）——Set 会把负 TTL 写成永久键而回填 PX 负值直接失败（语义分裂）；0=缺省 24h，正值=缓存时长（v0.17.0 审计 P2-2）", cfg.TTL))
	}
	nullTTL := cfg.NullTTL
	if nullTTL == 0 {
		// 0 = 未设置 → 使用默认 1 分钟（防穿透默认开启）；
		// 负值保留原值（显式禁用），写入 null marker 前以 nullTTL > 0 判断。
		nullTTL = defaultNullTTL
	}

	c := &RedisCache[T]{
		client:  client,
		cfg:     cfg,
		nullTTL: nullTTL,
		// 默认编解码判定必须在下方「缺省填充」之前（填充后无法区分用户
		// 显式传 defaultSerializer 与未传）。
		defaultJSON: cfg.Serializer == nil && cfg.Deserializer == nil,
		log:         logx.Delegating("cache-redis"),
		// 分片形态判定必须早于任何读写：决定世代守卫脚本与降级单键路径
		// 的选择（P1-1）。nil client 落入 default ⇒ false，仅用于构造期
		// 校验的实例不会真的发命令。
		sharded: redisslot.IsSharded(client),
	}
	if cfg.Logger != nil {
		c.log = cfg.Logger
	}

	if c.cfg.Serializer == nil {
		c.cfg.Serializer = defaultSerializer[T]
	}
	if c.cfg.Deserializer == nil {
		c.cfg.Deserializer = defaultDeserializer[T]
	}

	return c
}

// Get 获取缓存（纯缓存查询，不自动回填）。
// 返回 (nil, nil) 表示数据不存在 — 包括 key 不存在和命中 null marker 两种情况。
// 调用方需要区分 null marker 时用 Exists；需要原始字节用 GetBytes。
func (c *RedisCache[T]) Get(ctx context.Context, key string) (*T, error) {
	ctx = contextx.OrBackground(ctx)
	val, _, err := c.getInternal(ctx, key)
	return val, err
}

// getInternal 是 Get 的单键读入口，返回 (值, 是否命中 null marker, error)。
// 命中 null marker 时返回 (nil, true, nil)；
// key 不存在返回 (nil, false, nil)；
// 命中旧版本 Set(key, nil) 写出的精确 "null" 时返回 (nil, false, nil)
// （#258 升级兼容：按 miss 处理以便回源覆盖自愈）；
// 命中有效值返回 (&T, false, nil)；
// 命中损坏条目（反序列化失败）同样返回 (nil, false, nil)——与空字节同口径
// 按 miss 处理（#213）。
// GetOrLoad 不再走本方法：miss 路径用 snapshot 的同 slot 双键 Lua 脚本
// 同时取条目与世代（P1-1/P1-4），判定逻辑与 Get 共用 decodeEntry，口径
// 不漂移。
func (c *RedisCache[T]) getInternal(ctx context.Context, key string) (*T, bool, error) {
	data, err := c.client.Get(ctx, c.fullKey(key)).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, false, nil
		}
		return nil, false, pkgerrors.Wrapf(err, "cache get")
	}
	val, isNullMarker := c.decodeEntry(key, data)
	return val, isNullMarker, nil
}

// decodeEntry 解释条目原始字节，返回 (值, 是否命中 null marker)。
// data 为 nil/空、旧版本 "null"、损坏条目一律按 miss 返回 (nil, false)；
// 精确哨兵 nullValue 返回 (nil, true)。Get 与 GetOrLoad 的快照读共用同一
// 判定，避免两个读入口口径漂移。
func (c *RedisCache[T]) decodeEntry(key string, data []byte) (*T, bool) {
	// 空值标记命中（仅认精确哨兵）：ekit 写入的 null marker 是 nullValue
	// 字符串。len==0 曾一并当作 null——SetRaw/损坏写入的空字节会被永久
	// 伪造成"数据不存在"，GetOrLoad 不再调 Source（防穿透变永久伪 miss），
	// 且 GetBytes 只认哨兵，两个读入口口径不一致。
	// 空字节按"条目损坏"处理：视为未命中走回源覆盖，既不伪 null 也不反序列化报错。
	if len(data) == 0 {
		return nil, false
	}
	if string(data) == nullValue {
		return nil, true
	}
	// 升级兼容（#258）：旧版本 Set(key, nil) 经内置 JSON 序列化写出精确
	// "null" 字节；json.Unmarshal("null", &result) 是无错 no-op ⇒ 旧实现
	// 把它还原成 &T{} 零值伪命中，GetOrLoad 见 result != nil 直接返回、
	// 永不回源。按 **miss**（而非 null marker）处理：标记会短路 Source，
	// 旧条目将永远无法自愈；miss 让 GetOrLoad 回源并覆盖，首次读即修复。
	// 仅内置编解码启用（自定义字节值域不替调用方解释）。
	//
	// ⚠️ 保留裁决（2026-12-04 深度审计 authoritative）：旧写侧 Set(nil) 的
	// TTL 是 cfg.TTL（缺省 24h）或 SetWithTTL 任意值——与 NullTTL（仅
	// null marker）无关；滚动升级中新读者可能先于旧写者上线，窗口未关闭。
	// 本兼容保留至 0.18/1.0（成本=内置 JSON 路径一次精确字符串比较）。
	if c.isLegacyJSONNull(data) {
		return nil, false
	}

	var result T
	if err := c.cfg.Deserializer(data, &result); err != nil {
		// 非空但不可反序列化的条目（SetRaw 写入非 JSON、部分写入、序列化
		// 格式变更、他人绕过封装直写）同样按"条目损坏 → miss"处理（#213），
		// 与上方空字节口径对齐：此前硬报错会让 GetOrLoad 短路返回、Source
		// 永不被调用，坏条目存活到 TTL（缺省 24h）期间所有读取全部失败且
		// 无自愈路径。归一为 miss 后 Source 回源覆盖即完成自愈；纯 Get 调用
		// 方拿到与"key 不存在"一致的 miss 口径（GetBytes 仍原样返回原始
		// 字节，需要区分损坏与否的走它）。仅告警不阻断。
		c.log.Error("corrupt entry, treating as miss", "key", key, logx.ErrKey, err)
		return nil, false
	}
	return &result, false
}

// GetOrLoad 获取缓存，未命中时通过 Source 加载并回填（Cache-Aside 模式）。
// 必须配置 Source 函数，否则等同于 Get。
//
// 命中 null marker 时直接返回 (nil, nil)，**不会**再调 Source，
// 避免对不存在的 key 形成 thundering-herd 击穿。
func (c *RedisCache[T]) GetOrLoad(ctx context.Context, key string) (*T, error) {
	ctx = contextx.OrBackground(ctx)
	fullKey := c.fullKey(key)

	// 1. 单次同 slot 双键脚本原子快照：条目值与世代 token 取自**同一时刻**
	// （v0.17.0 深度审计 P1-1；v0.18.0 P1-4 把 MGET 换成 Lua GET×2——
	// MGET 对 WRONGTYPE 键返回 nil 会把类型冲突当 miss 覆盖）。旧实现 miss
	// 后先 GET entry、再 GET gen 两次串行读，写落在两次读之间时 genBefore
	// 读到的是**写后**的新 token，Source 返回旧值后回填 Lua 比对通过 ⇒ 旧值
	// 覆盖新值（TOCTOU）。快照内值与世代不可能跨越一次写；条目已存在直接
	// 按命中返回，miss 路径仍是 1 RTT。
	//
	// 分片形态下不可镜像键（见 genKey godoc）不能发双键脚本（CROSSSLOT），
	// 降级为无守卫单键 GET：拿不到世代痕迹 ⇒ 回填也无守卫（doc.go 语义）。
	mirrorable := c.generationMirrorable(fullKey)
	var (
		entry     []byte
		genBefore string
		err       error
	)
	if mirrorable {
		entry, genBefore, err = c.snapshot(ctx, fullKey)
	} else {
		c.warnGenerationDegraded()
		entry, err = c.getEntryUnguarded(ctx, fullKey)
	}
	if err != nil {
		return nil, err
	}
	result, isNullMarker := c.decodeEntry(key, entry)
	if result != nil {
		return result, nil
	}
	if isNullMarker {
		// 命中 null marker：直接返回，不调 Source（防穿透）
		return nil, nil
	}

	// 2. 缓存未命中，调用 source
	if c.cfg.Source == nil {
		return nil, nil
	}

	// data#357：genBefore 与条目值同属上一跳快照——Source 执行期间的写后
	// 失效（Del/Set 族，含其他实例的）会换掉 token，回填比对不等即整笔放弃
	// （generation.go 的竞态推演）。命中路径零额外读。
	source, err := c.cfg.Source(ctx, key)
	if err != nil {
		return nil, err
	}

	// 3. 回填缓存（代数守卫：gen 未变才写；放弃是安全的——失效刚发生，
	// 下一次读重新回源拿新值，自愈。回填 best-effort 契约不变。不可镜像键
	// 降级为无守卫 SET。）
	if source == nil {
		// 缓存空值防穿透：nullValue 哨兵（#247）——写的是精确哨兵字节而非
		// "null" JSON，读路径按 null marker 识别（防穿透语义成立）。marker
		// 与值回填同走代数守卫（被删行复活的 marker 同样不得穿越失效）。
		if c.nullTTL > 0 {
			if mirrorable {
				c.backfillGuarded(ctx, fullKey, genBefore, nullValue, c.nullTTL)
			} else {
				c.backfillUnguarded(ctx, fullKey, nullValue, c.nullTTL)
			}
		}
		return nil, nil
	}

	data, err := c.cfg.Serializer(source)
	if err != nil {
		c.log.Error("serialize error", "key", key, logx.ErrKey, err)
		return source, nil // 序列化失败仍返回数据
	}

	if mirrorable {
		c.backfillGuarded(ctx, fullKey, genBefore, string(data), c.effectiveTTL())
	} else {
		c.backfillUnguarded(ctx, fullKey, string(data), c.effectiveTTL())
	}

	return source, nil
}

// getEntryUnguarded 是无世代快照的单键 GET（分片形态下不可镜像键的降级
// 读路径）：语义与 getInternal 一致（miss 返回 nil，不报 redis.Nil）。
func (c *RedisCache[T]) getEntryUnguarded(ctx context.Context, fullKey string) ([]byte, error) {
	data, err := c.client.Get(ctx, fullKey).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, nil
		}
		return nil, pkgerrors.Wrapf(err, "cache get")
	}
	return data, nil
}

// snapshot 用一次同 slot 双键 Lua 脚本取条目键与世代键的**同一时刻**快照
// （GetOrLoad miss 路径专用，P1-1/P1-4）。KEYS[1]=entry、KEYS[2]=gen；返回
// {v,g}：缺失为 nil，字符串为 string（防御性接受 []byte/false）。WRONGTYPE
// 由脚本内 redis.call 上抛（不再被 MGET 的 nil 吞掉），绝不把冲突键当 miss。
// data==nil 表示条目不存在；gen=="" 表示无世代痕迹（与回填 Lua「缺失按
// 空串」口径一致）。
func (c *RedisCache[T]) snapshot(ctx context.Context, fullKey string) ([]byte, string, error) {
	vals, err := snapshotPair.Run(ctx, c.client, []string{fullKey, c.genKey(fullKey)}).Slice()
	if err != nil {
		return nil, "", pkgerrors.Wrapf(err, "cache snapshot")
	}
	var data, gen []byte
	if len(vals) > 0 {
		data = snapshotField(vals[0])
	}
	if len(vals) > 1 {
		gen = snapshotField(vals[1])
	}
	return data, string(gen), nil
}

// snapshotField 把 Lua 快照返回的元素归一为字节：nil/false 表示缺失（Lua
// 的 GET 缺失返回 false，经 RESP 通常落成 nil，此处两者都防御）；string
// 与 []byte 是正常值形态。其他类型按缺失处理（脚本只可能返回这几种）。
func snapshotField(v any) []byte {
	switch v := v.(type) {
	case nil:
		return nil
	case bool:
		// Lua false = 键不存在；true 不是 GET 的返回形态。
		return nil
	case string:
		return []byte(v)
	case []byte:
		return v
	default:
		return nil
	}
}

// GetBytes 获取原始字节数据（不经过序列化）。
func (c *RedisCache[T]) GetBytes(ctx context.Context, key string) ([]byte, error) {
	ctx = contextx.OrBackground(ctx)
	fullKey := c.fullKey(key)
	data, err := c.client.Get(ctx, fullKey).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, nil
		}
		return nil, err
	}
	if string(data) == nullValue {
		return nil, nil
	}
	return data, nil
}

// Set 设置缓存。
//
// value == nil fail-fast（#247）：默认 JSON 序列化对 nil 指针产出字节 "null"，
// 读路径 json.Unmarshal("null", &result) 是无错 no-op ⇒ Get 返回 &T{}
// **零值伪命中**；同操作的 LocalCache 则存 nil、Get 返回 (nil, nil)，同一
// cache.Cache[T] 接口跨后端语义分叉。写侧继续拒绝：新写入不应制造
// 「存了个值、读出来是零值」的静默语义。表达「数据不存在」请走 GetOrLoad
// 的 null marker（见 NullTTL），删除键请走 Del。
//
// 升级兼容（#258，保留裁决 2026-12-04）：v0.16.6 前旧代码经 Set(nil) 写出
// 的 "null" 条目在**内置编解码器**下按 miss 读并回源自愈——旧写侧 TTL 是
// cfg.TTL（缺省 24h）或 SetWithTTL 任意值，滚动升级窗口未关闭，本兼容
// 至少保留至 0.18/1.0。
func (c *RedisCache[T]) Set(ctx context.Context, key string, value *T) error {
	ctx = contextx.OrBackground(ctx)
	if value == nil {
		return pkgerrors.New("cache Set: value 为 nil——序列化型后端未定义 nil 值编码，写 \"null\" 字节会被读路径还原成零值伪命中（#247）；表达「无值」请走 GetOrLoad 的 null marker，删除键请走 Del")
	}
	fullKey := c.fullKey(key)

	data, err := c.cfg.Serializer(value)
	if err != nil {
		return pkgerrors.Wrapf(err, "cache serialize")
	}

	// data#357：覆盖写同样推进世代（对齐 LocalCache #200「Del/覆盖写都
	// 推进」口径）——在途回源不得穿越显式写。主写与 bump 在同一 Lua 脚本
	// 内原子完成（1 RTT；两键同 slot，Cluster 下不再走 MULTI——P1-2）；
	// 分片形态下不可镜像键降级为无守卫单键 SET（P1-1）。
	return c.setEntry(ctx, fullKey, data, c.effectiveTTL())
}

// effectiveTTL 返回本实例的生效 TTL（redisx#164，缺省口径单源）：
// cfg.TTL == 0（未设置）→ 24h 缺省；> 0 原样。GetOrLoad 回填与 Set 两个
// 写入口径从此编译期绑定同一实现，不再「注释里说口径一致」；与
// SetWithTTL 的 ttl<=0 fail-fast（#113）的显式自定义口径边界不变。
// cfg.TTL < 0 由 NewRedisCache 构造期 panic 拦截（P2-2），此处不再有负值。
func (c *RedisCache[T]) effectiveTTL() time.Duration {
	if c.cfg.TTL == 0 {
		return defaultTTL
	}
	return c.cfg.TTL
}

// SetWithTTL 设置缓存（自定义 TTL）。
//
// ttl 必须 > 0，<=0 返回错误（#113）：go-redis 对 TTL=0 不下发 EX ⇒ 写出
// **永久键**——与本类型 Set 的「TTL=0 → 24h 缺省」口径在同一结构体上构成
// 两种相反语义，零值笔误（漏传时长/时长变量未初始化）会静默落成不过期键，
// 且经 twolevel.SetWithTTL 双层转发时 L1/L2 同时放大。对齐仓内护栏哲学
// （distlock/ratelimit 对同类零值笔误 fail-fast）：显式自定义 TTL 却 <=0 视为
// 调用方 bug，响亮拒绝，不猜缺省也不写永久键。
//
// value == nil 同样 fail-fast（#247，护栏与 Set 同口径）：nil 经默认 JSON
// 序列化写 "null" 字节，Get 读回零值伪命中，且与 LocalCache 的 (nil, nil)
// 口径跨后端分叉——自定义 TTL 的写入口不豁免该契约。
func (c *RedisCache[T]) SetWithTTL(ctx context.Context, key string, value *T, ttl time.Duration) error {
	ctx = contextx.OrBackground(ctx)
	if ttl <= 0 {
		return pkgerrors.Newf("cache SetWithTTL: ttl 必须 > 0（得到 %s）——0 会经 go-redis 写成永久键，与 Set 的 24h 缺省口径冲突（#113）", ttl)
	}
	if value == nil {
		return pkgerrors.New("cache SetWithTTL: value 为 nil——序列化型后端未定义 nil 值编码，写 \"null\" 字节会被读路径还原成零值伪命中（#247）；表达「无值」请走 GetOrLoad 的 null marker，删除键请走 Del")
	}
	fullKey := c.fullKey(key)

	data, err := c.cfg.Serializer(value)
	if err != nil {
		return pkgerrors.Wrapf(err, "cache serialize")
	}

	// data#357：同 Set——显式写推进世代，主写与 bump 同一 Lua 脚本原子完成；
	// 分片形态下不可镜像键降级为无守卫单键 SET（P1-1）。
	return c.setEntry(ctx, fullKey, data, ttl)
}

// SetRaw 设置原始字节数据（不经过序列化）。
//
// 契约约束：data 不得以 \x00 开头——该前缀保留为 null 标记（见 nullValue）。
// 写入精确等于哨兵的字节会被读路径按 null marker 处理（Get/GetBytes 返回
// nil、GetOrLoad 不回源）；写入其他 \x00 开头值属违反契约，不认作 null，
// 走反序列化（默认 JSON 下报错）。
//
// ttl 必须 > 0，<=0 返回错误（redisx#172，与 [RedisCache.SetWithTTL] 的 #113
// 护栏同口径）：go-redis 对 TTL=0 不下发 EX ⇒ 静默写成永久键——显式自定义
// ttl 的入口对零值笔误（漏传时长/时长变量未初始化）一律响亮拒绝，不猜缺省
// 也不写永久键。
func (c *RedisCache[T]) SetRaw(ctx context.Context, key string, data []byte, ttl time.Duration) error {
	ctx = contextx.OrBackground(ctx)
	if ttl <= 0 {
		return pkgerrors.Newf("cache SetRaw: ttl 必须 > 0（得到 %s）——0 会经 go-redis 写成永久键，与 Set 的 24h 缺省口径冲突（#113/#172）", ttl)
	}
	// data#357：SetRaw 也是写面，同 Set 推进世代（裸字节写不豁免守卫契约；
	// 主写与 bump 同一 Lua 脚本，P1-2；不可镜像键降级单键 SET，P1-1）。
	fullKey := c.fullKey(key)
	return c.setEntry(ctx, fullKey, data, ttl)
}

// Del 删除缓存。
func (c *RedisCache[T]) Del(ctx context.Context, key string) error {
	ctx = contextx.OrBackground(ctx)
	// data#357：失效留世代痕迹，在途回源不穿越（generation.go）。DEL 与
	// bump 同一 Lua 脚本原子完成（P1-2：替代 MULTI/TxPipeline，两键同 slot）；
	// 分片形态下不可镜像键降级为单键 DEL（P1-1）。
	return c.delEntry(ctx, c.fullKey(key))
}

// DelBatch 批量删除缓存。
//
// 空 keys 为幂等 no-op（不报错）——Redis DEL 要求至少 1 个 key，裸 DEL
// 会报 wrong number of arguments，此处显式短路对齐 cachetest 契约。
//
// **部分成功可观测**（v0.18.0 审计 P2-10）：仍用非事务 Pipeline 逐键执行
// （go-redis 对 Cluster 按 slot 路由，同 slot 同批、跨 slot 自动分组），
// 但返回的错误改为**逐命令聚合**（errors.Join，与根包 pipeline.ExecChecked
// 的聚合先例同型），不再只透传 go-redis 的首条错误：任一键失败时返回非
// nil，但**其余键可能已删除成功**（管道非事务、失败不回滚；单键脚本内
// DEL 已执行而 bump 失败时同样如此）。错误按 `键名` 标注来源；Redis 协议
// 无法区分「键原本不存在」与「已删除」，需要整体一致结果时直接**重试
// 整批**即可——DEL 幂等，重复删除无副作用。传输级失败（命令未发出）时逐
// 个 Cmd.Err 均为非 nil；若 execErr 非 nil 而逐条皆成功（理论不可达）仍
// 兜底上抛，不吞错。
func (c *RedisCache[T]) DelBatch(ctx context.Context, keys ...string) error {
	ctx = contextx.OrBackground(ctx)
	if len(keys) == 0 {
		return nil
	}
	// data#357：可镜像键逐键留世代痕迹（每个键一个「DEL + bump」Lua 脚本，
	// 脚本内两键同 slot）；分片形态下不可镜像键降级为单键 DEL（P1-1），
	// 绝不产生跨 slot 的多键命令。
	pipe := c.client.Pipeline()
	cmds := make([]redis.Cmder, len(keys))
	for i, key := range keys {
		fullKey := c.fullKey(key)
		if !c.generationMirrorable(fullKey) {
			c.warnGenerationDegraded()
			cmds[i] = pipe.Del(ctx, fullKey)
			continue
		}
		token, err := newGenerationToken()
		if err != nil {
			return pkgerrors.Wrapf(err, "cache generation token")
		}
		cmds[i] = pipe.Eval(ctx, delWithGenerationSource, []string{fullKey, c.genKey(fullKey)}, token, ttlutil.Millis(genTTL))
	}
	_, execErr := pipe.Exec(ctx)

	errs := make([]error, 0, len(cmds))
	for i, cmd := range cmds {
		if err := cmd.Err(); err != nil {
			errs = append(errs, fmt.Errorf("cache delbatch %q: %w", c.fullKey(keys[i]), err))
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	if execErr != nil {
		return fmt.Errorf("cache delbatch: %w", execErr)
	}
	return nil
}

// MGet 批量获取（契约见 pkg/cache.BatchGetter——缺席语义与 (nil, nil)
// 双关一致：不存在与 null marker 一律缺席；纯读不回填、不触发 Source）。
// 损坏条目（反序列化失败）按 miss 缺席（#213，与 getInternal 单键口径
// 一致），不整批报错。
//
// 缺席键的消费方应回退 GetOrLoad——真 miss 回源回填，marker 命中在
// 本实现的 GetOrLoad 内短路，两种情况都不会重复回源。
//
// 客户端形态与执行路径（#341）：
//   - 单节点/哨兵/主从：按 [defaultMGetChunkSize]（500）键/批切片循环发
//     单条 MGET，逐批汇总——大批次（如 5 万键）不再一次性发送，单批语义
//     与整批一致，结果口径不变；
//   - *redis.ClusterClient：go-redis v9.24+ 对 MGET 等多键命令原生按
//     slot 拆分、逐分片执行并按原键序合并（executeMultiShard），跨 slot
//     不缺键；本方法的分批上限依然生效（分批在客户端发起前完成）；
//   - *redis.Ring：go-redis 对单条命令一律按**首键**的 ring 一致性哈希
//     路由（cmdShard），MGET 不按分片拆分——其余分片的键被**静默**当
//     miss 返回。本实现自动降级为**逐键 GET**（每键一次往返，命中/缺席/
//     损坏口径与分批路径完全一致），并在每实例首次遇到时 Warn 一次
//     （不刷屏）；需要批量读性能请迁移 ClusterClient（v9.24+ 原生按
//     slot 分片）。
//
// 判定边界（审计 P3-3 收口）：Ring 降级只识别**裸 *redis.Ring**——自定义
// UniversalClient 包装器内的 Ring 不被识别（类型断言为 false），将按普通
// 客户端走单条 MGET（跨分片键静默缺键）。包装 Ring 请自行逐键读取或用
// 裸 Ring 构造本缓存。
func (c *RedisCache[T]) MGet(ctx context.Context, keys ...string) (map[string]*T, error) {
	ctx = contextx.OrBackground(ctx)
	if len(keys) == 0 {
		return map[string]*T{}, nil
	}
	fullKeys := make([]string, len(keys))
	for i, key := range keys {
		fullKeys[i] = c.fullKey(key)
	}

	// Ring 降级（#341）：裸 MGET 按首键路由只命中单一分片，其余分片键
	// 静默缺键（连错误都没有）。逐键 GET 是唯一对全分片正确的读法。
	if redisslot.IsRing(c.client) {
		c.warnRingMGetDegraded()
		return c.mGetBySingleGet(ctx, keys, fullKeys)
	}

	chunk := mgetChunkSize
	if chunk <= 0 {
		chunk = defaultMGetChunkSize
	}
	out := make(map[string]*T, len(keys))
	for start := 0; start < len(keys); start += chunk {
		end := min(start+chunk, len(keys))
		if err := c.mGetBatch(ctx, keys[start:end], fullKeys[start:end], out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// mGetBatch 执行**一批** MGET 并把命中真值合并进 out（keys 与 fullKeys
// 等长对齐；解码口径见 decodeBatchEntry）。
func (c *RedisCache[T]) mGetBatch(ctx context.Context, keys, fullKeys []string, out map[string]*T) error {
	res, err := c.client.MGet(ctx, fullKeys...).Result()
	if err != nil {
		return pkgerrors.Wrapf(err, "cache mget")
	}
	for i, raw := range res {
		if raw == nil {
			continue // key 不存在
		}
		s, ok := raw.(string)
		if !ok {
			continue
		}
		if v, ok := c.decodeBatchEntry(keys[i], s); ok {
			out[keys[i]] = v
		}
	}
	return nil
}

// mGetBySingleGet 是 Ring 形态的降级读路径（#341）：逐键 GET，每键一次
// 往返。任一键传输级失败即整批报错（与 MGET 单命令的失败口径一致——
// 返回 nil map, err，不给「半结果」）；缺席与损坏条目的判定与分批路径
// 共用 decodeBatchEntry，口径不漂移。
func (c *RedisCache[T]) mGetBySingleGet(ctx context.Context, keys, fullKeys []string) (map[string]*T, error) {
	out := make(map[string]*T, len(keys))
	for i, fullKey := range fullKeys {
		data, err := c.client.Get(ctx, fullKey).Bytes()
		if err != nil {
			if errors.Is(err, redis.Nil) {
				continue // key 不存在：缺席
			}
			return nil, pkgerrors.Wrapf(err, "cache mget")
		}
		if v, ok := c.decodeBatchEntry(keys[i], string(data)); ok {
			out[keys[i]] = v
		}
	}
	return out, nil
}

// decodeBatchEntry 解码批量读（MGET 元素 / 单键 GET 字节）命中的条目，
// 返回 (值, 是否入结果)。null marker、旧 "null"（#258）、空/损坏条目
// 一律缺席（false）——与 getInternal 单键口径逐项对齐；损坏只记日志
// 不整批失败（#213）。两个读路径共用本判定，口径不再各写一份。
func (c *RedisCache[T]) decodeBatchEntry(key, s string) (*T, bool) {
	if s == nullValue {
		return nil, false // null marker 命中：缺席（消费方回退 GetOrLoad 享受短路）
	}
	// 升级兼容（#258，与 getInternal 同口径）：旧版本 Set(key, nil) 写出
	// 的精确 "null" 按 miss 缺席，消费方回退 GetOrLoad 时回源覆盖自愈。
	if c.isLegacyJSONNull([]byte(s)) {
		return nil, false
	}
	if len(s) == 0 {
		return nil, false // 损坏条目按 miss（与 getInternal 口径一致）
	}
	var v T
	if err := c.cfg.Deserializer([]byte(s), &v); err != nil {
		// 损坏条目按 miss 缺席（#213）：单键 getInternal 已归一为 miss，
		// 此处口径对齐——一条坏数据不再让整批硬失败（其余命中键照常返回）。
		c.log.Error("corrupt entry, treating as miss", "key", key, logx.ErrKey, err)
		return nil, false
	}
	return &v, true
}

// warnRingMGetDegraded 每实例一次性 Warn（sync.Once，#341）：Ring 下的
// MGET 按首键路由会静默缺键，降级逐键 GET 是正确性换往返数的取舍，必须
// 留一条可发现的告警，同时避免每批/每请求刷屏。
func (c *RedisCache[T]) warnRingMGetDegraded() {
	c.ringMGetWarn.Do(func() {
		c.log.Warn("cache: *redis.Ring 的 MGET 只按首键路由（其余分片键被静默当 miss 返回），已降级为逐键 GET（往返数=键数）；批量读性能请迁移 ClusterClient（go-redis v9.24+ 原生按 slot 分片）")
	})
}

// 编译期能力契约：RedisCache 具备批量读取能力。
var _ cache.BatchGetter[int] = (*RedisCache[int])(nil)
var _ cache.BatchGetter[string] = (*RedisCache[string])(nil)

// Exists 检查缓存是否存在。
func (c *RedisCache[T]) Exists(ctx context.Context, key string) (bool, error) {
	ctx = contextx.OrBackground(ctx)
	n, err := c.client.Exists(ctx, c.fullKey(key)).Result()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// Refresh 刷新缓存（删除后重新从 Source 加载）。
//
// 必须配置 Source 函数——未配置时**入口 fail-fast 返回 error**（redisx#215），
// 在 Del 之前拦截：纯缓存用法（只配 Prefix/TTL，Set/Get 完全合法）按 godoc
// 字面调 Refresh 时，旧实现先 Del 再走 GetOrLoad，而 GetOrLoad 在 Source==nil
// 时返回 (nil, nil)——调用方拿到「刷新完成、值为 nil」，实际缓存已被清空且
// 永不回源（把 nil 当「数据不存在」写回业务层即静默数据丢失）。
//
// Del 失败直接上抛（redisx#215），不再只记日志：删除失败后 GetOrLoad 读到
// 的是旧值，旧值冒充刷新结果返回同样是错误面断裂；中止即中止，调用方可重试。
func (c *RedisCache[T]) Refresh(ctx context.Context, key string) (*T, error) {
	ctx = contextx.OrBackground(ctx)
	if c.cfg.Source == nil {
		return nil, pkgerrors.New("cache Refresh: Source not configured")
	}
	if err := c.Del(ctx, key); err != nil {
		return nil, pkgerrors.Wrapf(err, "cache refresh del")
	}
	return c.GetOrLoad(ctx, key)
}

func (c *RedisCache[T]) fullKey(key string) string {
	return c.cfg.Prefix + key
}

// nullValue 是 null marker（空值缓存标记）的哨兵字节串。
//
// 保留前缀契约：以 \x00 开头的值保留为 null 标记专用——合法 JSON 序列化
// 输出不会出现以裸 \x00 开头的字节（控制字符会被转义为 \u0000 文本），
// 普通值不会自然撞上该前缀；SetRaw 等原始写入入口**不得写入以 \x00
// 开头的值**。读路径按**精确相等**识别 null marker：等于 nullValue 的
// 条目按 null 处理（Get/GetBytes 返回 nil、GetOrLoad 不回源）；其余
// \x00 开头值不认作 null（走反序列化，默认 JSON 下报错）——保留的是
// 前缀空间，不是前缀通配语义。
//
// 历史：v0.4.0 前哨兵为 "__NULL__"，可被 SetRaw 合法写入精确碰撞（写入
// 字面 "__NULL__" 即被永久误判为"数据不存在"），故改为 \x00 保留前缀。
const nullValue = "\x00oekit:null"

// legacyJSONNull 是历史版本 Set(key, nil) 经内置 JSON 序列化写出的精确
// 字节串（#258 升级兼容的判定值）。
const legacyJSONNull = "null"

// isLegacyJSONNull 判定条目是否为旧版本写出的 "null" 伪值。仅在内置
// Serializer/Deserializer 下启用（defaultJSON）；自定义编解码器自行定义
// 字节语义，本实现不替它把 "null" 解释成 miss。
func (c *RedisCache[T]) isLegacyJSONNull(data []byte) bool {
	return c.defaultJSON && string(data) == legacyJSONNull
}

func defaultSerializer[T any](v *T) ([]byte, error) {
	return json.Marshal(v)
}

func defaultDeserializer[T any](data []byte, v *T) error {
	return json.Unmarshal(data, v)
}
