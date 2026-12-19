package kv

import (
	"container/list"
	"context"
	"sync"
	"time"
)

// LocalStore 是 [Store] 的进程内后端：TTL map + 可选 LRU 上限 + 可选后台
// 清扫（#377）。单机部署 / 本地开发 / 测试用它——零外部依赖、零网络往返。
// 用 [NewLocalStore] 构造。
//
// 并发口径：单一互斥锁保护全部状态。单机门面的调用频度下锁竞争可忽略
// （临界区内只有 map 读写与 LRU 指针移动，无 I/O）；需要更高吞吐时分片
// 是后话，不为假想规模提前复杂化。
//
// 过期口径：读路径惰性判定（命中即查 expireAt，过期条目顺手回收），后台
// 清扫只负责批量回收内存——两者结果一致，清扫器挂掉不影响正确性（与
// redis 惰性过期 + 主动过期的双通道同构）。
type LocalStore struct {
	mu    sync.Mutex
	keys  map[string]*list.Element // key → LRU 节点
	lru   *list.List               // 前端 = 最近访问
	nowFn func() time.Time
	maxEn int // 0 = 不设上限

	sweepEvery time.Duration // >0 自定义间隔；0 = 缺省；-1 = 关闭（选项暂存）
	sweeper    *time.Ticker  // nil = 清扫关闭
	done       chan struct{} // 关闭清扫 goroutine 的信号
	stopOnce   sync.Once
}

// 编译期钉住：LocalStore 实现 Store。
var _ Store = (*LocalStore)(nil)

// kvEntry 是单个 key 的载荷：string 与 hash 互斥（kind 区分），整 key 一
// 个过期时刻（redis 语义：TTL 按 key 计）。key 名进条目是为了 LRU 淘汰时
// 能定位 map 键（list.Element 只持一个 Value）。
type kvEntry struct {
	key      string
	kind     entryKind
	value    string
	fields   map[string]string
	expireAt time.Time // zero = 永久
}

type entryKind uint8

const (
	stringKind entryKind = iota
	hashKind
)

// defaultSweepInterval 是后台清扫的缺省间隔。
const defaultSweepInterval = time.Minute

// expired 判定条目是否已过期（now >= expireAt 即过期，到点即逝）。
func (e *kvEntry) expired(now time.Time) bool {
	return !e.expireAt.IsZero() && !now.Before(e.expireAt)
}

// LocalOption 是 NewLocalStore 的函数选项。
type LocalOption func(*LocalStore)

// WithMaxEntries 限制最大 key 数（0 = 不设上限，缺省）。超限时的淘汰顺序：
// 先批量回收已过期条目，仍超限再按 LRU 从最久未访问端逐个淘汰，直到腾出
// 空间——与 redis 的 maxmemory + allkeys-lru 行为同构（内存有界优先于
// 保留旧数据）。
func WithMaxEntries(n int) LocalOption {
	return func(s *LocalStore) { s.maxEn = n }
}

// WithSweepInterval 设置后台清扫间隔（缺省 1 分钟）：周期性批量回收已
// 过期条目。只影响内存占用，不影响正确性——读路径的惰性判定独立兜底。
func WithSweepInterval(d time.Duration) LocalOption {
	return func(s *LocalStore) { s.sweepEvery = d }
}

// WithNoSweep 关闭后台清扫 goroutine（嵌入式 / 短命进程 / 测试）：过期
// 条目靠读路径惰性判定 + [LocalStore.Sweep] 手动回收。
func WithNoSweep() LocalOption {
	return func(s *LocalStore) { s.sweepEvery = -1 }
}

// WithClock 注入时钟（缺省 time.Now），供 TTL 过期获得确定性测试。nil
// 显式回退缺省时钟。
func WithClock(f func() time.Time) LocalOption {
	return func(s *LocalStore) {
		if f != nil {
			s.nowFn = f
		}
	}
}

// NewLocalStore 构造进程内 KV 后端。构造即启动后台清扫（WithNoSweep 可
// 关闭）；[LocalStore.Close] 停止清扫并清空状态。
func NewLocalStore(opts ...LocalOption) *LocalStore {
	s := &LocalStore{
		keys:       make(map[string]*list.Element),
		lru:        list.New(),
		nowFn:      time.Now,
		sweepEvery: defaultSweepInterval,
		done:       make(chan struct{}),
	}
	for _, opt := range opts {
		opt(s)
	}
	interval := s.sweepEvery
	if interval == 0 {
		interval = defaultSweepInterval
	}
	if interval > 0 {
		s.sweeper = time.NewTicker(interval)
		go s.sweepLoop()
	}
	return s
}

// Close 停止后台清扫并清空全部状态。之后 Store 仍可用（重新开始积累），
// 但清扫器不再重启——长命进程请勿在运行期调用。
func (s *LocalStore) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopOnce.Do(func() {
		if s.done != nil {
			close(s.done)
		}
	})
	if s.sweeper != nil {
		s.sweeper.Stop()
	}
	s.keys = make(map[string]*list.Element)
	s.lru.Init()
}

// sweepLoop 是后台清扫循环（NewLocalStore 启动，Close 收口）。
func (s *LocalStore) sweepLoop() {
	for {
		select {
		case <-s.done:
			return
		case <-s.sweeper.C:
			s.mu.Lock()
			s.sweepExpiredLocked()
			s.mu.Unlock()
		}
	}
}

// Sweep 手动执行一轮过期回收（WithNoSweep 场景的显式口），返回回收数。
func (s *LocalStore) Sweep() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sweepExpiredLocked()
}

// sweepExpiredLocked 批量回收已过期条目（调用方持锁），返回回收数。
func (s *LocalStore) sweepExpiredLocked() int {
	now := s.nowFn()
	removed := 0
	for k, el := range s.keys {
		if e := el.Value.(*kvEntry); e.expired(now) {
			s.lru.Remove(el)
			delete(s.keys, k)
			removed++
		}
	}
	return removed
}

// evictLocked 超限淘汰（调用方持锁）：先批量清已过期，仍超限再从 LRU
// 尾端（最久未访问）逐个淘汰，直到 len < max。无上限（max<=0 即未配
// WithMaxEntries）时是 no-op——缺省写路径不做全表过期扫描，过期回收交给
// 读路径惰性判定与后台清扫。
func (s *LocalStore) evictLocked(max int) {
	if max <= 0 {
		return
	}
	s.sweepExpiredLocked()
	for len(s.keys) >= max {
		el := s.lru.Back()
		if el == nil {
			break
		}
		s.lru.Remove(el)
		delete(s.keys, el.Value.(*kvEntry).key)
	}
}

// putLocked 落盘条目：已存在的 key 原地覆写并前移，新 key 尾插为前端。
// 调用方持锁。
func (s *LocalStore) putLocked(e *kvEntry) {
	if el, ok := s.keys[e.key]; ok {
		el.Value = e
		s.lru.MoveToFront(el)
		return
	}
	s.keys[e.key] = s.lru.PushFront(e)
}

// GetString 实现 [Store.GetString]：命中前移 LRU；过期条目顺手回收（读
// 不计删除数，redis 口径）；hash key 上的 string 读返回 ErrWrongType。
func (s *LocalStore) GetString(_ context.Context, key string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowFn()
	el, ok := s.keys[key]
	if !ok {
		return "", false, nil
	}
	e := el.Value.(*kvEntry)
	if e.expired(now) {
		s.lru.Remove(el)
		delete(s.keys, key)
		return "", false, nil
	}
	if e.kind != stringKind {
		return "", false, ErrWrongType
	}
	s.lru.MoveToFront(el)
	return e.value, true, nil
}

// SetString 实现 [Store.SetString]：ttl<=0 ⇒ 永久键；对 hash key 写 string
// 是类型冲突（redis WRONGTYPE 口径）；超限先淘汰再落盘。
func (s *LocalStore) SetString(_ context.Context, key, value string, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowFn()
	if el, ok := s.keys[key]; ok {
		if e := el.Value.(*kvEntry); !e.expired(now) && e.kind != stringKind {
			return ErrWrongType
		}
	}
	s.evictLocked(s.maxEn)
	e := &kvEntry{key: key, kind: stringKind, value: value}
	if ttl > 0 {
		e.expireAt = now.Add(ttl)
	}
	s.putLocked(e)
	return nil
}

// Del 实现 [Store.Del]：过期 key 计 0 并顺手回收（redis 惰性过期口径）；
// 未过期 key 计入删除数。
func (s *LocalStore) Del(_ context.Context, keys ...string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowFn()
	var removed int64
	for _, key := range keys {
		el, ok := s.keys[key]
		if !ok {
			continue
		}
		e := el.Value.(*kvEntry)
		s.lru.Remove(el)
		delete(s.keys, key)
		if !e.expired(now) {
			removed++
		}
	}
	return removed, nil
}

// HGetString 实现 [Store.HGetString]：整 key 过期 ⇒ 全部字段一起消失；
// string key 上的散列读返回 ErrWrongType。
func (s *LocalStore) HGetString(_ context.Context, key, field string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowFn()
	el, ok := s.keys[key]
	if !ok {
		return "", false, nil
	}
	e := el.Value.(*kvEntry)
	if e.expired(now) {
		s.lru.Remove(el)
		delete(s.keys, key)
		return "", false, nil
	}
	if e.kind != hashKind {
		return "", false, ErrWrongType
	}
	v, ok := e.fields[field]
	if !ok {
		return "", false, nil
	}
	s.lru.MoveToFront(el)
	return v, true, nil
}

// HSet 实现 [Store.HSet]：key 不存在则创建 hash；对 string key 是类型
// 冲突；覆盖旧字段值；整 key LRU 前移。对已过期 key 写入 = 复活为全新
// hash（旧字段与旧 TTL 一并作废，redis 口径）。
func (s *LocalStore) HSet(_ context.Context, key, field, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowFn()
	if el, ok := s.keys[key]; ok {
		if e := el.Value.(*kvEntry); !e.expired(now) && e.kind != hashKind {
			return ErrWrongType
		}
	}
	s.evictLocked(s.maxEn)
	if el, ok := s.keys[key]; ok {
		if e := el.Value.(*kvEntry); e.expired(now) {
			// 复活路径：过期条目原地替换为全新 hash。
			el.Value = &kvEntry{key: key, kind: hashKind, fields: map[string]string{field: value}}
			s.lru.MoveToFront(el)
			return nil
		}
		e := el.Value.(*kvEntry)
		e.fields[field] = value
		s.lru.MoveToFront(el)
		return nil
	}
	s.putLocked(&kvEntry{key: key, kind: hashKind, fields: map[string]string{field: value}})
	return nil
}

// HDel 实现 [Store.HDel]：返回实际删除的字段数；字段删光后 key 随之消失
// （redis 语义）；过期 key 的字段计 0 并顺手回收整 key。
func (s *LocalStore) HDel(_ context.Context, key string, fields ...string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowFn()
	el, ok := s.keys[key]
	if !ok {
		return 0, nil
	}
	e := el.Value.(*kvEntry)
	if e.expired(now) {
		s.lru.Remove(el)
		delete(s.keys, key)
		return 0, nil
	}
	if e.kind != hashKind {
		return 0, ErrWrongType
	}
	var removed int64
	for _, f := range fields {
		if _, ok := e.fields[f]; ok {
			delete(e.fields, f)
			removed++
		}
	}
	if len(e.fields) == 0 {
		s.lru.Remove(el)
		delete(s.keys, key)
	}
	return removed, nil
}

// Expire 实现 [Store.Expire]：key 存在且未过期 ⇒ 设 TTL 返回 true；key
// 不存在或已过期 ⇒ false 不设置（redis EXPIRE 口径）；ttl<=0 ⇒ 到点即逝
// （立即过期删除）。
func (s *LocalStore) Expire(_ context.Context, key string, ttl time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.nowFn()
	el, ok := s.keys[key]
	if !ok {
		return false, nil
	}
	e := el.Value.(*kvEntry)
	if e.expired(now) {
		s.lru.Remove(el)
		delete(s.keys, key)
		return false, nil
	}
	if ttl <= 0 {
		// redis EXPIRE 非正 TTL：立即删除（DEL 语义），返回 true。
		s.lru.Remove(el)
		delete(s.keys, key)
		return true, nil
	}
	e.expireAt = now.Add(ttl)
	return true, nil
}
