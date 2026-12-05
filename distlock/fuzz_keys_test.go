package distlock

import (
	"strings"
	"testing"

	"github.com/oekit/redisx/internal/redisslot"
)

// FuzzSemaphoreOwnerKey 覆盖 v0.18.0 P1-1 的 P1-1 判据：Semaphore 的主 ZSET
// 键与 owner 旁路 hash 键由同一多键 Lua 脚本访问，Cluster 下必须同 slot。
//
// 属性（单向蕴含，不要求不可镜像形态必然异槽——CRC 偶然碰撞是良性：
// 同槽时守卫照常工作，只是降级判据过于保守）：
//   - 可镜像形态（非空 hash tag，或非空且不含 '}'）→ SameSlot 恒真；
//   - SameSlot 为假 → 该 key 必须属于不可镜像形态（空键，或含 '}' 且无
//     有效 tag）。
//
// 违反即 P1-1 回归（会把 CROSSSLOT 留给服务端，或错误拒绝合法 key）。
func FuzzSemaphoreOwnerKey(f *testing.F) {
	for _, seed := range []string{
		"",
		"quota:git-sync",
		"quota:{git-sync}",
		"quota:{git-sync}:v2",
		"sem{}",  // 空 tag：不可镜像
		"a}b",    // 游离 '}'
		"a}b{c",  // '{' 之后无闭合：不可镜像
		"x{}{y}", // 空 tag + 后续 '}'
		"{",      // 只有 '{'：可镜像（无 '}'）
		"}",      // 只有 '}'
		"a{b",    // 不平衡 '{'：可镜像
		"{{a}}",  // 首个 tag 为 "{a"
		"}x{a}",  // '}' 在前但存在非空 tag：可镜像
		"用户:{分片}",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, key string) {
		owner := semaphoreOwnerKey(key)
		if redisslot.SameSlot(key, owner) {
			return // 同槽即 Cluster 安全（含不可镜像形态的偶然碰撞）
		}
		if fuzzSemaphoreKeyMirrorable(key) {
			t.Fatalf("P1-1 违反：可镜像 key=%q 的 ownerKey=%q 不同 slot（slot(key)=%d slot(owner)=%d）",
				key, owner, redisslot.HashSlot(key), redisslot.HashSlot(owner))
		}
	})
}

// fuzzSpecTag 按 Redis Cluster 规范复算非空 hash tag（独立于生产解析）。
func fuzzSpecTag(key string) (string, bool) {
	start := -1
	for i := 0; i < len(key); i++ {
		if key[i] == '{' {
			start = i
			break
		}
	}
	if start < 0 {
		return "", false
	}
	end := -1
	for i := start + 1; i < len(key); i++ {
		if key[i] == '}' {
			end = i
			break
		}
	}
	if end < 0 || end == start+1 {
		return "", false
	}
	return key[start+1 : end], true
}

// fuzzSemaphoreKeyMirrorable 是 semaphoreOwnerKey godoc 的「可镜像」结构判据：
// 非空 hash tag，或非空且不含 '}'。空键单列为不可镜像——"{ }:owner" 的 tag
// 为空，任何包装都无法让 tag 内容等于空 key。
func fuzzSemaphoreKeyMirrorable(key string) bool {
	if key == "" {
		return false
	}
	if _, ok := fuzzSpecTag(key); ok {
		return true
	}
	return !strings.ContainsRune(key, '}')
}
