// Package keyedlock 提供按 key 分流的进程内互斥（固定 256 条带，无状态、
// 无泄漏）。
//
// 用途（v0.18.0 深度审计 P1-2）：Semaphore 的 Acquire 是「脚本执行（Redis
// 侧定序）+ beginSession（进程侧登记 token/watchdog）」两步。同 identifier
// 并发 Acquire 时，若两次调用的 Redis 定序与进程调度序相反，本地表/watchdog
// 会与 Redis owner 错代：watchdog 首 tick 续期失败 → 误触发 onSlotLost、
// 清掉唯一 token，槽无人续期直到 slotTTL。
//
// 条带锁把「脚本 + beginSession」按 (信号量 key, identifier) 串行化，代价
// 是极低概率的条带碰撞（不同 key 共享一把锁只影响并发度，不影响正确性）。
// 跨进程同 identifier 并发 Acquire 无法用进程内锁解决——identifier 契约
// 要求全局唯一（文档已写明），跨进程代释放/接管不在支持范围。
// 生命周期: Experimental
package keyedlock

import (
	"hash/fnv"
	"sync"
)

const stripes = 256

// Striped 是固定条带的互斥集合（零值可用）。
type Striped struct {
	mu [stripes]sync.Mutex
}

// Lock 获取 key 对应条带的锁，返回解锁函数（必须调用）。
func (s *Striped) Lock(key string) (unlock func()) {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	mu := &s.mu[h.Sum32()%stripes]
	mu.Lock()
	return mu.Unlock
}
