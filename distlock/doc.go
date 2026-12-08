// Package distlock 提供分布式锁门面。
//
// 定义 Locker 接口，支持多种后端实现（Redis、etcd、ZooKeeper 等）。
// 当前提供 RedisLocker 实现。
//
// # 契约单源（etcdx#123，pkg v0.45.0 起）
//
// Locker 接口、三个哨兵错误（ErrLockNotAcquired / ErrLockTimeout /
// ErrLockNotHeld）与 WithLock 的实现已上提至 [github.com/oekit/pkg/distlock]
// 契约单源，本包以**别名/薄转发**消费：
//
//   - [Locker] = pkg/distlock.Locker（类型别名，同进程同一 interface 类型）；
//   - 三个哨兵是 pkg 侧同值变量的包级别名（文案不变，errors.Is 两侧任一
//     写法都命中——同进程只此一套哨兵值）；
//   - [WithLock] 薄转发 pkg 实现（签名/错误口径不变；释放失败的告警改由
//     pkg 记 log/slog，见 WithLock 注释）。
//
// 后端特有能力（自动续期、手动续期 Renew、最大持锁时长等）仍留在本包
// 具体类型/构造选项上，不进中立接口。跨后端互换（etcdx 等）从此共享同一
// 契约：同一份接口、同一套哨兵，不再靠注释互相提醒手工对账。
//
// # 核心特性
//
//   - Locker 接口（etcdx#123 契约单源的别名），面向接口编程
//   - SetNX 加锁 + Lua 原子释放（防止误删他人的锁）
//   - 支持单次尝试（TryLock）和带超时重试（Lock）
//   - 可选自动续期（WithAutoRenew，TryLock/Lock 对称生效，含最大生命周期
//     安全网）与手动续期（RedisLocker.Renew，Lua CAS 毫秒精度）；续期
//     watchdog 状态机在 Locker 与 Semaphore 单源同一份（#159）
//   - Semaphore 分布式信号量——ZSET 槽位配额（同一时刻 N 个持有者），
//     持有者崩溃后槽位 slotTTL 过期自愈；可选自动续期 watchdog
//     （WithSemaphoreAutoRenew，#126，与 Lock 的续期家族同构：间隔缺省
//     slotTTL/2、MaxAutoRenew 安全网、Release 即停）；Cluster 下 key 形态
//     实算同 slot 校验（病态键返回 ErrKeyNotClusterSafe）；可选命名空间
//     前缀（WithSemaphorePrefix，v0.19.0：有效键 = prefix=="" ? key :
//     prefix+":"+key，空串/未设置 = 不加前缀）
//   - 可选重试间隔抖动（WithRetryJitter，v0.19.0）：Lock 的等待在
//     interval×(1±ratio) 内均匀随机，打散同批实例的重试节奏；ratio=0
//     （默认）行为不变，超范围在构造期 panic
//   - BruteForceGuard 防爆破锁对组合口（#128）：分布式 Lockout + 进程内
//     降级实现（concurrency/ratelimit.Lockout）+ Redis 故障时的双实现
//     路由，阈值/窗口/锁定时长库内同源，Fail/Check/Reset 对外统一
//   - 便捷包装 WithLock（加锁→执行→自动释放；实现上提 pkg 契约单源）
//   - 可选无 Redis 时降级放行（单实例部署场景）
//   - 可选 per-instance 日志注入（WithLogger / WithSemaphoreLogger，#120）：
//     watchdog 告警只进注入的 logger；缺省实例私有的 logx.Delegating("distlock")，
//     与历史行为一致
//   - 可选锁/槽丢失回调（WithOnLockLost / WithSemaphoreOnLockLost，#257）：
//     自动续期发现锁已丢失或达最大生命周期放弃续期时同步触发，应用可立即
//     取消长临界区工作/健康检查转 red（丢锁后继续执行即静默脑裂）；watchdog
//     退出时以 CompareAndDelete 清理内部状态表，不再无界残留
//   - 支持 redis.UniversalClient（兼容单机、集群、哨兵模式）；Lockout
//     三键共享 hash-tag，集群上 Lua 多键访问合法（#119）
//
// # 快速接入（推荐配合 ekit/data/redisx 使用）
//
//	redisClient, _ := redisx.NewClientFromAddr("localhost:6379", "", 0)
//	locker := distlock.NewRedisLocker(redisClient.Client(), distlock.WithPrefix("myservice"), distlock.WithGracefulDegradation())
//
//	// 便捷包装（推荐）
//	err := distlock.WithLock(ctx, locker, "deploy:myapp:dev", 5*time.Minute, 10*time.Second, func() error {
//	    return doDeploy()
//	})
//
// # 完整服务集成示例
//
// 服务启动时初始化 Locker，建议作为全局变量或依赖注入：
//
//	var locker distlock.Locker
//
//	func init() {
//	    redisClient, err := redisx.NewClientFromAddr("localhost:6379", "", 0)
//	    if err != nil {
//	        log.Fatal(err)
//	    }
//	    locker = distlock.NewRedisLocker(
//	        redisClient.Client(),
//	        distlock.WithPrefix("myservice"),
//	        distlock.WithGracefulDegradation(),
//	        distlock.WithOnLock(func(key string, acquired bool, err error) {
//	            if err != nil {
//	                log.Printf("[distlock] lock error: key=%s err=%v", key, err)
//	            }
//	        }),
//	    )
//	}
//
// # 使用场景
//
// 场景一：定时任务互斥（推荐 WithLock）
//
// 多实例部署时，确保只有一个实例执行定时任务：
//
//	err := distlock.WithLock(ctx, locker, "cron:daily-report", 10*time.Minute, 30*time.Second, func() error {
//	    return generateDailyReport()
//	})
//	if errors.Is(err, distlock.ErrLockTimeout) {
//	    log.Println("其他实例正在执行，跳过")
//	    return nil
//	}
//
// 场景二：资源操作保护（TryLock 单次尝试）
//
// 防止并发操作同一资源，失败立即返回：
//
//	ownerID, err := locker.TryLock(ctx, "order:"+orderID, 30*time.Second)
//	if errors.Is(err, distlock.ErrLockNotAcquired) {
//	    return errors.New("订单正在处理中，请稍后重试")
//	}
//	if err != nil {
//	    return err
//	}
//	defer locker.Unlock(ctx, "order:"+orderID, ownerID)
//	return processOrder(orderID)
//
// 场景三：部署流水线（Lock 带超时）
//
// 等待锁释放后执行部署：
//
//	ownerID, err := locker.Lock(ctx, "deploy:"+env, 5*time.Minute, 10*time.Minute)
//	if err != nil {
//	    return errors.Wrapf(err, "获取部署锁失败")
//	}
//	defer locker.Unlock(ctx, "deploy:"+env, ownerID)
//	return runDeploy(env)
//
// 同批实例同时启动时，固定重试间隔会让它们始终同相争抢（周期性尖峰）；
// WithRetryJitter 把每次等待打散到 interval×(1±ratio)：
//
//	locker := distlock.NewRedisLocker(redisClient.Client(),
//	    distlock.WithRetryInterval(100*time.Millisecond),
//	    distlock.WithRetryJitter(0.3), // 每次等待 70ms~130ms 均匀随机
//	)
//	ownerID, err := locker.Lock(ctx, "deploy:"+env, 5*time.Minute, 10*time.Minute)
//
// ratio 合法范围 [0,1)，0（默认）不抖动；超范围在构造期 panic。抖动只改变
// 重试节奏，不改变 timeout 的严格上界：到点后不再投递新尝试，启用抖动时
// 单次等待还会按剩余 timeout 截断。
//
// 场景四：任务互斥 + 长任务续期（TryLock 自动续期 / 手动 Renew）
//
// 非阻塞获取 + 持有期自动续期（WithAutoRenew 对 TryLock 与 Lock 对称生效）：
//
//	locker := distlock.NewRedisLocker(client,
//	    distlock.WithAutoRenew(),
//	    distlock.WithRenewInterval(10*time.Second),
//	    distlock.WithMaxAutoRenew(-1), // 数小时长任务：取消 10×ttl 上限
//	)
//	ownerID, err := locker.TryLock(ctx, "cron:sync", 30*time.Second)
//	if errors.Is(err, distlock.ErrLockNotAcquired) {
//	    return ErrTaskRunning // 被占快速失败，不排队
//	}
//	defer locker.Unlock(ctx, "cron:sync", ownerID)
//
// 或自管 watchdog 显式续期（不受 WithMaxAutoRenew 约束）：
//
//	ok, err := locker.(*distlock.RedisLocker).Renew(ctx, "cron:sync", ownerID, 30*time.Second)
//	if err == nil && !ok {
//	    return ErrLockLost // 锁已丢失/易主，必须停止工作
//	}
//
// 场景五：全局并发上限（Semaphore 分布式信号量）
//
// 多实例共享「同一时刻最多 N 个」的配额，崩溃持有者的槽位在 slotTTL 后
// 自动回收。长任务（克隆+推送之类可跑几十分钟）开启自动续期 watchdog
// （#126，与 Lock 的 WithAutoRenew 家族同构——不再需要下游手拼 watchdog）：
//
//	sem := distlock.NewSemaphore(redisClient.Client(), "git-sync", 4, 30*time.Second,
//	    distlock.WithSemaphoreAutoRenew(),
//	    distlock.WithSemaphoreMaxAutoRenew(-1), // 数小时长任务：取消 10×slotTTL 上限
//	    distlock.WithSemaphorePrefix("quota"),  // 命名空间前缀：实际键 quota:git-sync
//	)
//	id := instanceID + ":" + taskID
//	ok, err := sem.Acquire(ctx, id) // false = 配额已满
//	if err != nil || !ok {
//	    return ErrTooBusy
//	}
//	defer sem.Release(ctx, id) // watchdog 随 Release 停止
//
// 或自管 watchdog 显式续期（不受 WithSemaphoreMaxAutoRenew 约束）：
//
//	if ok, err := sem.Renew(ctx, id); err == nil && !ok {
//	    return ErrSlotLost // 槽已过期回收/配额被接管，重新 Acquire
//	}
//
// WithSemaphorePrefix("quota") 给全部 Redis 键加命名空间：上面的信号量实际
// 使用 ZSET "quota:git-sync" 与 owner 旁路 hash "{quota:git-sync}:owner"。
// 有效键 = prefix=="" ? key : prefix+":"+key——空串/未设置 = 不加前缀（保持
// v0.18 行为）；与 Locker 的 WithPrefix("") 会生成 ":key" 的历史怪癖不同，
// 本选项把空串定义为「无命名空间」。前缀原样拼接（已带尾部冒号会得到双
// 冒号），owner 键与 Cluster 同 slot 校验均基于加前缀后的有效键。
//
// Semaphore 的 key / identifier 契约（v0.18.0 硬化）：
//
//   - key 形态与 Cluster：主 ZSET 与 owner 旁路 hash 由同一多键 Lua 脚本
//     访问，Redis Cluster 要求同 slot。key 含**非空** hash-tag（如
//     "quota:{git-sync}"）或不含 '}' 时，旁路键可精确镜像同 slot；空 tag
//     "sem{}" 或含 '}' 无有效 tag（"a}b"）在分片客户端（Cluster/Ring）上
//     会在发命令前返回 [ErrKeyNotClusterSafe]（单机/哨兵/主从不受影响）。
//     推荐 "quota:{业务名}" 形态。
//   - 命名空间前缀（v0.19.0，WithSemaphorePrefix）：全部 Redis 键统一加
//     prefix+":"，有效键 = prefix=="" ? key : prefix+":"+key；空串/未设置
//     = 不加前缀（与 Locker 的 WithPrefix("") 生成 ":key" 的历史怪癖不同）。
//   - identifier 必须**全局唯一**（推荐「实例 ID:任务 ID」）：会话 token 按
//     identifier 绑定，Release/Renew 只作用于本实例 Acquire 建立的会话；
//     无本地会话时 Release 是幂等 no-op。不支持凭 identifier 跨进程代释放
//     （token 无从校验，放行会重新引入误删新会话的竞态），跨进程同
//     identifier 并发 Acquire 也不在支持面。
//   - owner hash 是槽的旁路索引（identifier → 会话 token），TTL =
//     max(2×slotTTL, 1min)，每次 acquire/renew 刷新；全体持有者死亡后自行
//     过期，不随高基数 identifier 无界增长。若 hash 被逐出/外部删除，
//     Release 记 Warn 后仍按幂等成功返回，槽由 slotTTL 回收。
//
// 场景六：登录防爆破（BruteForceGuard 防爆破锁对，#128）
//
// 分布式 Lockout（跨实例共享计数）+ 进程内降级实现的一等组合口，阈值/
// 窗口/锁定时长库内同源，Redis 故障时（MemFallback 打开）自动路由进程内
// 实现——装配知识单源，下游不再整包手搓：
//
//	guard := distlock.NewBruteForceGuard(redisClient, distlock.GuardConfig{
//	    KeyPrefix:   "zeus:lockout:",
//	    MaxFails:    5,
//	    Window:      10 * time.Minute,
//	    LockTTL:     15 * time.Minute,
//	    MemFallback: true, // Redis 故障降级到进程内 Lockout（单实例有界）
//	})
//	defer guard.Close(ctx) // 释放惰性构建的降级层后台清扫 goroutine（#221）
//	if locked, _ := guard.Check(ctx, "user:42"); locked {
//	    return ErrTooManyAttempts // 429，余量经 guard.Check 查询
//	}
//	if err := verifyCredential(); err != nil {
//	    locked, _ := guard.Fail(ctx, "user:42")
//	    if locked {
//	        return ErrTooManyAttempts
//	    }
//	    return err
//	}
//	_ = guard.Reset(ctx, "user:42") // 登录成功解封（幂等）
//
// # 增量选项（v0.19.0，additive：不传时行为与 v0.18 完全一致）
//
//   - WithSemaphorePrefix(prefix string) SemaphoreOption：给 Semaphore 的
//     **全部** Redis 键加命名空间前缀。有效 key = prefix=="" ? key :
//     prefix+":"+key；空串/未设置 = 不加前缀（v0.18 行为），与 Locker 的
//     WithPrefix("") → ":key" 历史怪癖语义不同。owner 旁路键由有效键推导，
//     Cluster 同 slot 校验与 ErrKeyNotClusterSafe 文案都使用有效键。
//   - WithRetryJitter(ratio float64) RedisLockerOption：给 Lock 的重试间隔
//     加均匀随机抖动。实际等待 = interval×(1 + ratio×(2u-1))，u∈[0,1)，
//     即 interval×(1±ratio)；ratio 合法范围 [0,1)，0（默认）不抖动、行为
//     与 v0.18 一致，超范围在构造期 panic。抖动只打散同批实例的重试节奏，
//     不改变 timeout 的严格上界（启用抖动时单次等待按剩余 timeout 截断）。
//
// 对应示例见上文场景三（WithRetryJitter）与场景五（WithSemaphorePrefix）。
//
// # 错误处理
//
// 包名下有三个哨兵错误（etcdx#123 契约单源后为 pkg/distlock 同值变量的
// 别名），用于判断锁获取失败的原因：
//
//   - [ErrLockNotAcquired]：TryLock 时锁被占用（非阻塞失败）
//   - [ErrLockTimeout]：Lock 超时未获取到锁
//   - [ErrLockNotHeld]：Unlock 时锁不存在或已易主（#115，本次未删任何锁，
//     调用方不得继续假装持有）——与 [Renew] 返回 (false, nil) 的「锁已丢失」
//     同一语义（redisx#174 补列）：收到任一形态即说明自己已不再持有锁，
//     **不得继续在临界区内工作**（继续执行会与新持有者并发）。重试 Unlock
//     返回本哨兵可能表示上一次已成功释放（结果未决时的重试属幂等成功，
//     不是新故障，E4）
//   - [ErrKeyNotClusterSafe]：Semaphore 的 key 在分片客户端下无法与 owner
//     旁路键同 slot（空 tag "sem{}" / 含 '}' 无有效 tag），发命令前拒绝
//
// 其他错误表示 Redis 通信问题，应记录日志并适当处理。
//
// # TTL 与超时建议
//
//   - TTL（锁持有时间）：应大于业务执行时间，防止锁提前过期
//   - Timeout（获取超时）：根据业务容忍度设置，建议为 TTL 的 2-3 倍
//   - 重试间隔：默认 100ms，可通过 WithRetryInterval 调整；多实例同批重试
//     可用 WithRetryJitter 加 ±ratio 抖动（默认关闭，不影响 timeout 上界）
//
// # 降级模式
//
// 启用 WithGracefulDegradation 后，当 Redis 不可用时（client 为 nil）：
//   - TryLock 返回 ("no-redis", nil)
//   - Lock 返回 ("no-redis", nil)
//   - Unlock 返回 nil
//
// 适用于开发环境或单实例部署场景，不建议在生产集群中使用。
// 生命周期: Stable
package distlock
