// Package kv 提供后端中立的 KV 门面（#377）：同一套 (value, found, err)
// 三态契约，本地内存后端与 Redis 后端二选一——单机部署不再被强制拉起
// Redis，分布式部署换回 Redis 后端时业务代码零改动。
//
// # 为什么不是把 redisx.Client 抽成接口
//
// redisx.Client 的 40+ 方法全部返回 go-redis 命令类型（*redis.StringCmd 等），
// 抽接口意味着本地后端要伪造 go-redis 命令对象——把「封装」做成「模拟器」。
// 门面只在**语义层**收口（读/写/删/散列六个操作），与 #375 的 GetString /
// HGetString 三态助手同型；需要 Pipeline/Lua/发布订阅等 Redis 特有能力时
// 直接用 redisx.Client，不必经过门面。
//
// # 双后端语义对齐
//
// 两个后端跑同一套契约测试（contract_test.go），逐条钉住：
//
//   - key miss 归一为 (value=="", found=false, err=nil)；真实故障原样上抛
//     （本地后端几乎不产生错误，Redis 后端超时/连接/服务端错误原样透传）；
//   - SetString 的 ttl<=0 与 redisx.Set 同口径（#216）：**不过期（永久键）**，
//     要过期显式传正值；
//   - TTL 按 key 计（redis 语义）：整 key 过期 ⇒ 散列字段一起消失；
//     对过期后的 key 再 HSet = 全新 key；
//   - string 与 hash 是互斥类型（redis 语义）：string key 上 HGetString、
//     hash key 上 GetString 返回 ErrWrongType；
//   - Del / HDel 返回实际删除条数；删除不存在的 key 不是错误。
//
// # 后端选择
//
// 本地后端（[NewLocalStore]）：进程内 TTL map + 可选 LRU 上限 + 可选后台
// 清扫，零外部依赖、零网络往返；单机 / 本地开发 / 测试用它。Redis 后端
// （[NewRedisStore]）：委托 [redisx.Client] 的三态助手与同名命令，跨进程
// 共享、多实例部署用它。
//
// 生命周期: Experimental
package kv
