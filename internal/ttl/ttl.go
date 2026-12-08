// Package ttl 提供 Redis PX 参数的毫秒量化护栏（单源）。
//
// 为什么需要下限 1ms：`SET ... PX 0` 或 PX 负值会被 Redis 以
// "invalid expire time" 拒绝；亚毫秒 TTL（Milliseconds()==0）曾让回填脚本
// 静默失败（cache 侧只记日志）与锁续期参数非法。go-redis 自身对 SET 的
// formatMs 也把亚毫秒抬到 1ms——本包把同一口径用于所有**脚本内** PX 参数
// （脚本不经 go-redis 的 formatMs）。
//
// v0.18.0：cache 与 distlock 两个包此前各有一份逐字相同的 ttlMillis
// （注释还互相「对齐」），收编为本包单源。
// 生命周期: Experimental
package ttl

import "time"

// Millis 把 TTL 量化成 Redis PX 用的毫秒值，下限 1ms。
//
// 非正值（0/负）在公开入口已被拒绝（SetWithTTL/SetRaw ttl<=0 返回错误、
// 构造期负 TTL fail-fast），本函数只兜底亚毫秒与调用方遗漏的防御分支——
// 永远返回 ≥1，保证脚本参数合法。
func Millis(d time.Duration) int64 {
	ms := d.Milliseconds()
	if ms < 1 {
		return 1
	}
	return ms
}
