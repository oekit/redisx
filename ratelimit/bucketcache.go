package ratelimit

import (
	"sync"
	"sync/atomic"
)

// bucketCache 是 per-key 降级桶缓存（redisx#242）：把 PeriodLimit.bucketFor 与
// ResilientLimiter.localFor 两份逐行同构的「sync.Map + 工厂 → per-key
// singleflight 桶缓存」下沉为单源，两侧只差注入的 build 闭包——PeriodLimit
// 注入 bucketBuildFor（自定义工厂/配额推导），ResilientLimiter 注入 local
// （本地兜底工厂）。语义与下沉前完全一致：
//   - 工厂调用经 entry.once 收敛为 per-key singleflight（#166/#127）：并发
//     首次降级只有一个 goroutine 调用工厂，其余等待并拿到同一实例；
//   - 桶跨请求共享（#125：随用随建 = 故障期间每个请求都拿到全新满桶 =
//     限流失效）；
//   - 工厂返回 nil 不缓存：下次降级再调工厂（按 key 动态提供/收回语义）；
//   - clear 清空全部条目（回切/Close 清扫，#167，防高基数 key 长故障窗口
//     后常驻内存）。
//
// # 清扫竞态与代数化（epoch）
//
// 「建桶」与「回切清扫」并发交错时（恢复观测与降级路径并发），朴素实现
// 存在窗口：建桶方记完 fallbackSeen 后，清扫方 CAS+clear 抢先跑完，建桶方
// 的条目**落库在 clear 之后**——旧降级周期的桶穿越清扫存活，下一故障窗口
// 直接命中陈旧桶（上次窗口的余量状态），「每故障窗口一个干净桶周期」的
// 单飞契约出现间隙。clear 先推进 epoch、get 全程以快照 epoch 校验
// （LoadOrStore 落库后与工厂返回后各校验一次，过期即自摘重试），保证
// clear 完成后缓存里不会有早于本次清扫的条目。epoch 只在 bucketCache 内部
// 使用，宿主无感。
type bucketCache struct {
	// build 返回 key 的兜底桶，仅在缓存 miss 时经 entry.once 单飞调用；由
	// 宿主构造期注入，判定路径只读。工厂可能在不同 key 上并发调用，须
	// 自行保证并发安全。
	build func(key string) LocalLimiter
	// m 是底层缓存：key → *bucketEntry，判定路径并发读写。
	m sync.Map
	// epoch 是清扫代数：clear 每执行一次自增一；条目登记创建时的代数，
	// get 以快照比对识别「穿越清扫」的陈旧条目。
	epoch atomic.Uint64
}

// get 返回 key 的兜底桶：Load 命中直接复用缓存实例；miss 时经 entry.once
// 单飞调 build 并 LoadOrStore，此后跨请求共享同一实例。工厂返回 nil 时该
// key 的「无桶」结论不缓存（仅当缓存仍指向本条目时删除——并发窗口里可能
// 已有更新条目，不可误删）。
//
// epoch 校验：条目登记创建时代数快照；Load 命中的条目若代数落后于当前
// （清扫竞态遗留）则摘除重建；LoadOrStore 赢得落库、工厂返回后若代数已
// 推进（建桶期间发生过 clear），同样自摘重试——代价是跨代数边界工厂可能
// 被再次调用（恰一次契约按「每代数一次」口径成立，工厂本就要求并发
// 安全）。循环有界：epoch 只增不减，每轮要么命中同代条目要么推进重建。
func (c *bucketCache) get(key string) LocalLimiter {
	for {
		ep := c.epoch.Load()
		if v, ok := c.m.Load(key); ok {
			e := v.(*bucketEntry)
			if e.epoch.Load() != ep {
				// 陈旧条目（穿越清扫）：摘除后重走，拿当前代的新桶
				if c.m.CompareAndDelete(key, v) {
					continue
				}
				// 被并发方抢先摘除/替换：Load 下一轮拿新状态
				continue
			}
			return e.get()
		}
		// Load miss 与 LoadOrStore 之间无同步也安全：并发双方各持一个 entry，
		// 落选者的 entry 因 once 未触发而从未调用工厂，零副作用、即弃。
		e := &bucketEntry{build: func() LocalLimiter { return c.build(key) }}
		e.epoch.Store(ep)
		actual, _ := c.m.LoadOrStore(key, e)
		if actual != e {
			winner := actual.(*bucketEntry)
			if winner.epoch.Load() != ep {
				// 赢家条目是清扫竞态遗留的陈旧代：摘除后重走
				if c.m.CompareAndDelete(key, actual) {
					continue
				}
				continue
			}
			lim := winner.get()
			if lim == nil {
				// 与落库方同款：nil 结论不缓存，仍指向赢家条目时摘除
				if cur, ok := c.m.Load(key); ok && cur == actual {
					c.m.Delete(key)
				}
			}
			return lim
		}
		lim := e.get()
		if lim == nil {
			// 工厂返回 nil：该 key 的「无桶」结论不缓存。仅当缓存仍指向本条目
			// 时删除（并发窗口里可能已有更新条目，不可误删）。
			if cur, ok := c.m.Load(key); ok && cur == any(e) {
				c.m.Delete(key)
			}
			return nil
		}
		// 桶已建：若建桶期间发生过清扫（epoch 推进），本桶属于旧降级周期
		// ——自摘并重试，下一轮按当前代重建（不穿越清扫存活）。
		if c.epoch.Load() != ep {
			if c.m.CompareAndDelete(key, e) {
				continue
			}
			continue
		}
		return lim
	}
}

// clear 清空全部缓存条目（回切/Close 清扫，#167）。先推进 epoch 再扫描：
// 扫描时只摘「登记代数落后于新代」的条目；与建桶方并发时，建桶方要么
// 已落库（代数落后，被本扫描摘除）、要么在校验点自摘——两条路都不穿越
// 清扫存活。
func (c *bucketCache) clear() {
	c.epoch.Add(1)
	now := c.epoch.Load()
	c.m.Range(func(k, v any) bool {
		if v.(*bucketEntry).epoch.Load() < now {
			c.m.Delete(k)
		}
		return true
	})
}

// bucketEntry 是降级桶缓存条目（redisx#166）：once 把「工厂调用」从
// check-then-act 收敛为 per-key singleflight——并发首次降级时只有一个
// goroutine 调用工厂，其余等待并拿到同一实例（不再出现「Load miss 与
// LoadOrStore 之间无同步，落选者的桶实例被丢弃、自定义工厂被重复调用」
// 与「工厂只调一次（#127）」承诺不符的形态）。工厂返回 nil 时条目不驻留
// 缓存（保持「nil 不缓存、下次降级再调工厂」的按 key 动态提供/收回语义）。
type bucketEntry struct {
	once  sync.Once
	build func() LocalLimiter
	// epoch 是条目登记的创建代数快照（清扫竞态识别，见 bucketCache）。
	epoch atomic.Uint64
	lim   LocalLimiter
}

// get 触发（或等待）本条目的单次工厂调用。
func (e *bucketEntry) get() LocalLimiter {
	e.once.Do(func() { e.lim = e.build() })
	return e.lim
}
