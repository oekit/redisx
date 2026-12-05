package redisslot

import (
	"strings"
	"testing"
)

// 本文件是 v0.18.0 纯函数面（CRC16 槽位 + hash-tag 语义 + 镜像形态判据）
// 的模糊/属性测试。断言全部在测试内独立复算：不依赖生产 crc16/tag 的
// 中间结果自证，也不为测试新增任何导出符号。

// fuzzRefCRC16 是测试内独立复算的 CRC16-XMODEM（多项式 0x1021，初值 0，
// 无反射无终异或）。与生产 crc16 同规格但独立实现，用于交叉校验
// HashSlot 的槽位计算（实现与断言同错的经典陷阱）。
func fuzzRefCRC16(data []byte) uint16 {
	var crc uint16
	for _, b := range data {
		crc ^= uint16(b) << 8
		for bit := 0; bit < 8; bit++ {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}

// fuzzSpecTag 按 Redis Cluster 规范原文独立实现 tag 解析（显式下标循环，
// 不复用生产实现的 IndexByte 写法）：首个 '{' 与其后首个 '}' 之间的内容；
// 无 '{'、无闭合 '}'、或空内容（"{}"）都视为无 tag。
func fuzzSpecTag(key string) string {
	start := -1
	for i := 0; i < len(key); i++ {
		if key[i] == '{' {
			start = i
			break
		}
	}
	if start < 0 {
		return ""
	}
	end := -1
	for i := start + 1; i < len(key); i++ {
		if key[i] == '}' {
			end = i
			break
		}
	}
	if end < 0 || end == start+1 {
		return ""
	}
	return key[start+1 : end]
}

// fuzzRefSlot 是 HashSlot 的独立参考实现：非空 tag 用 tag 字节、
// 否则用整键字节做 CRC16-XMODEM 后对 16384 取模。
func fuzzRefSlot(key string) int {
	if tg := fuzzSpecTag(key); tg != "" {
		return int(fuzzRefCRC16([]byte(tg))) % SlotCount
	}
	return int(fuzzRefCRC16([]byte(key))) % SlotCount
}

// fuzzMirrorGenKey 复刻 cache.genKey 的字符串构造（cache 依赖本包，不能
// 反向 import）：
//   - 非空 tag T → "gen:{T}:<fullKey>"；
//   - 无 tag      → "gen:{<fullKey>}"。
func fuzzMirrorGenKey(fullKey string) string {
	if tg := fuzzSpecTag(fullKey); tg != "" {
		return "gen:{" + tg + "}:" + fullKey
	}
	return "gen:{" + fullKey + "}"
}

// FuzzHashSlotDeterministic：同输入恒等 + slot 值域 + 与独立实现的交叉校验。
func FuzzHashSlotDeterministic(f *testing.F) {
	for _, seed := range []string{
		"", "foo", "bar",
		"{user1000}.following",
		"prefix{tag}suffix",
		"foo{}bar", "foo{bar", "a}b{c",
		"\x00\x00\x00",
		"用户:1",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, key string) {
		first, second := HashSlot(key), HashSlot(key)
		if first != second {
			t.Fatalf("HashSlot 非确定：key=%q 首次=%d 二次=%d", key, first, second)
		}
		if first < 0 || first >= SlotCount {
			t.Fatalf("HashSlot 越界：key=%q slot=%d，期望 [0,%d)", key, first, SlotCount)
		}
		if want := fuzzRefSlot(key); first != want {
			t.Fatalf("HashSlot 与独立 CRC16 实现不一致：key=%q got=%d want=%d", key, first, want)
		}
	})
}

// FuzzTagSemantics：tag 解析与 Redis Cluster 规范一致；非空 tag 时槽位只由
// tag 决定；无 tag（含空 tag "{}" 与无闭合）时槽位等于整键 CRC16。
func FuzzTagSemantics(f *testing.F) {
	for _, seed := range []string{
		"", "plain", "foo{}bar", "foo{bar", "a}b{c", "a}b", "}{",
		"{user1000}.following", "prefix{tag}suffix",
		"foo{bar}{zap}", "foo{{bar}}", "{}", "{{}}", "{a}",
		"a{b}c", "\x00{x}\x00",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, key string) {
		tg := tag(key)
		if spec := fuzzSpecTag(key); tg != spec {
			t.Fatalf("tag 与规范实现不一致：key=%q got=%q spec=%q", key, tg, spec)
		}
		if tg != "" {
			got, want := HashSlot(key), HashSlot(tg)
			if got != want {
				t.Fatalf("非空 tag 未决定槽位：key=%q tag=%q HashSlot(key)=%d HashSlot(tag)=%d", key, tg, got, want)
			}
			if ref := int(fuzzRefCRC16([]byte(tg))) % SlotCount; got != ref {
				t.Fatalf("非空 tag 槽位与独立 CRC16 不一致：key=%q tag=%q got=%d ref=%d", key, tg, got, ref)
			}
			return
		}
		// 无 tag：整键哈希一致性（测试内独立复算，不使用 "raw:"+key 之类
		// 会改变字节的前缀）。
		if got, want := HashSlot(key), int(fuzzRefCRC16([]byte(key)))%SlotCount; got != want {
			t.Fatalf("无 tag 键未按整键哈希：key=%q got=%d want=%d", key, got, want)
		}
	})
}

// FuzzMirrorForms 是 cache genKey 同槽承诺的属性测试（v0.18.0 P1-1 判据的
// 核心）：可镜像形态（非空 tag，或非空键且不含 '}'）构造出的世代键必须与
// 条目键同 slot；其余形态（空键、含 '}' 且无有效 tag）按降级判据**不**应
// 同槽——同槽即说明判据过于保守（可镜像却走了降级路径），异槽出现在前两
// 类形态则是真正的 CROSSSLOT 缺陷。两类反例都输出 key 与两个槽值。
func FuzzMirrorForms(f *testing.F) {
	for _, seed := range []string{
		"",
		"svc:user:1",
		"a{b",             // 不平衡 '{' 但无 '}'：可镜像
		"{tenant}:app:u1", // 非空 tag：可镜像
		"auth{}:u1",       // 空 tag：不可镜像
		"a}b",             // 游离 '}'：不可镜像
		"x{}{y}",          // 空 tag + 游离 '}'：不可镜像
		"}", "a}", "{}",
		"foo{bar}{zap}", "foo{{bar}}",
		"\x00}a", "用户}",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, fullKey string) {
		tg := tag(fullKey)
		gen := fuzzMirrorGenKey(fullKey)
		keySlot, genSlot := HashSlot(fullKey), HashSlot(gen)

		switch {
		case tg != "":
			if !SameSlot(fullKey, gen) {
				t.Fatalf("带 tag 的可镜像键跨槽：key=%q tag=%q gen=%q slot(key)=%d slot(gen)=%d", fullKey, tg, gen, keySlot, genSlot)
			}
		case fullKey != "" && !strings.Contains(fullKey, "}"):
			// 无 '}' 的非空键：gen 末追加的 '}' 让 tag 恰为完整 fullKey。
			if !SameSlot(fullKey, gen) {
				t.Fatalf("无 '}' 的可镜像键跨槽：key=%q gen=%q slot(key)=%d slot(gen)=%d", fullKey, gen, keySlot, genSlot)
			}
		default:
			// 不可镜像形态（v0.18.0 降级判据）：空键，或含 '}' 但无有效 tag。
			//
			// 注意这里**不能**硬断言「必然不同槽」：v0.18.0 的不可镜像性
			// 是**结构判据**（无法用任何包装让 tag 内容等于 fullKey），而
			// slot 只有 14 bit 有效位（CRC16 % 16384），任意两键偶然同槽的
			// 概率约 1/16384。10s 模糊测试首秒即命中一例（slot(key) ==
			// slot(gen) == 4649，见本包 testdata/fuzz/FuzzMirrorForms/
			// 7c794b5c81638621）。偶然同槽是良性的：运行期
			// generationMirrorable 用 SameSlot **实算**——同槽则走守卫路径
			// （多键脚本安全），异槽则降级为单键路径；结构判据只是保守
			// 上界。把 1/16384 的统计碰撞当缺陷会让本测试统计性失败，故
			// 只输出不失败；真正的不变量是上两个分支（可镜像 ⇒ 必同槽）。
			if fullKey != "" {
				if tg := tag(gen); tg != "" && tg == fullKey {
					t.Fatalf("结构判据自相矛盾：gen=%q 解析出非空 tag 等于 fullKey=%q", gen, fullKey)
				}
			}
			if SameSlot(fullKey, gen) {
				t.Logf("良性 CRC 碰撞（非缺陷，运行期实算同槽即走守卫路径）：key=%q gen=%q slot(key)=%d slot(gen)=%d", fullKey, gen, keySlot, genSlot)
			}
		}
	})
}

// FuzzSameSlotSymmetric：SameSlot 对称且与 HashSlot 定义一致（含自反）。
func FuzzSameSlotSymmetric(f *testing.F) {
	f.Add("foo", "bar")
	f.Add("{t}:a", "{t}:b")
	f.Add("a}b", "gen:{a}b}")
	f.Add("", "")
	f.Fuzz(func(t *testing.T, a, b string) {
		ab, ba := SameSlot(a, b), SameSlot(b, a)
		if ab != ba {
			t.Fatalf("SameSlot 不对称：a=%q b=%q SameSlot(a,b)=%v SameSlot(b,a)=%v", a, b, ab, ba)
		}
		if want := HashSlot(a) == HashSlot(b); ab != want {
			t.Fatalf("SameSlot 与 HashSlot 不一致：a=%q b=%q SameSlot=%v HashSlot(a)=%d HashSlot(b)=%d", a, b, ab, HashSlot(a), HashSlot(b))
		}
		if !SameSlot(a, a) {
			t.Fatalf("SameSlot 非自反：a=%q slot=%d", a, HashSlot(a))
		}
	})
}
