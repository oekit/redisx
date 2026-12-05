package cache

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/oekit/logx"
)

// 本文件覆盖 cache 读路径上的两个纯函数面（v0.18.0 审计后固化）：
//   - snapshotField：Lua 快照返回值 → 字节的归一（缺失/类型防御）；
//   - decodeEntry：条目原始字节 → (值, 是否 null marker)，含空字节、精确
//     哨兵、legacy JSON "null" 与损坏条目四条口径。
//
// 两者都不发 Redis 命令（nil client 即可），是 Get/GetOrLoad 两入口共用
// 的判定单源，适合直接做属性/模糊测试。

// FuzzSnapshotField：nil/false（及任何非 string/[]byte 类型）→ nil；
// string → 字节等价；[]byte → 原样；未知类型 → nil 且不 panic。
func FuzzSnapshotField(f *testing.F) {
	f.Add(uint8(0), []byte(nil))
	f.Add(uint8(1), []byte("ignored"))
	f.Add(uint8(2), []byte("ignored"))
	f.Add(uint8(3), []byte("value"))
	f.Add(uint8(3), []byte(""))
	f.Add(uint8(4), []byte{0x00, 0x01, 0xff})
	f.Add(uint8(5), []byte("ignored"))
	f.Add(uint8(6), []byte("ignored"))
	f.Add(uint8(7), []byte("ignored"))
	f.Fuzz(func(t *testing.T, kind uint8, data []byte) {
		var in any
		switch kind % 8 {
		case 0:
			in = nil
		case 1:
			in = false
		case 2:
			// true 不是 Lua GET 的返回形态，但归一函数对它同样按缺失处理，
			// 这条断言把「bool 分支恒 nil」的防御口径钉住。
			in = true
		case 3:
			in = string(data)
		case 4:
			in = data
		case 5:
			in = int(kind)
		case 6:
			in = float64(kind) / 2
		case 7:
			in = struct{ A int }{A: int(kind)}
		}

		got := snapshotField(in)
		switch kind % 8 {
		case 0, 1, 2, 5, 6, 7:
			if got != nil {
				t.Fatalf("snapshotField(kind=%d, %#v) = %q, want nil（缺失/未知类型按缺失处理）", kind%8, in, got)
			}
		case 3:
			if string(got) != string(data) {
				t.Fatalf("snapshotField(string) 字节不等价：in=%q got=%q", data, got)
			}
		case 4:
			if !bytes.Equal(got, data) {
				t.Fatalf("snapshotField([]byte) 未原样返回：in=%x got=%x", data, got)
			}
			if data != nil && got == nil {
				t.Fatalf("snapshotField([]byte) 丢掉了非 nil 输入：in=%x", data)
			}
		}
	})
}

// FuzzDecodeEntry：随机条目字节的 decodeEntry 契约：
//   - 不 panic；
//   - 精确 nullValue → (nil, true)，且 marker 命中只可能来自精确哨兵；
//   - 空字节 / 精确 legacy "null" → (nil, false)（内置 JSON 路径）；
//   - 其余字节的返回值与 json.Unmarshal 成败一致（成功 → 非 nil 值，
//     失败 → nil miss）；
//   - legacyJSONNull 判定只在 defaultJSON 时生效：自定义 Deserializer 的
//     缓存对 "null" 必须正常反序列化，不得按 miss 吞掉。
func FuzzDecodeEntry(f *testing.F) {
	defaultCache := NewRedisCache[testUser](nil, RedisConfig[testUser]{
		TTL:    time.Hour,
		Logger: logx.Nop(),
	})
	customCache := NewRedisCache[testUser](nil, RedisConfig[testUser]{
		TTL:    time.Hour,
		Logger: logx.Nop(),
		Deserializer: func(data []byte, v *testUser) error {
			// 永成功的自定义解码器：字节长度编码进 ID，用于证明该缓存
			// 不参与 legacy "null"（及任何内置 JSON 口径）判定。
			v.ID = len(data)
			v.Name = "custom"
			return nil
		},
	})
	if !defaultCache.defaultJSON {
		f.Fatal("内置 JSON 缓存构造后 defaultJSON 应为 true")
	}
	if customCache.defaultJSON {
		f.Fatal("自定义 Deserializer 缓存构造后 defaultJSON 应为 false")
	}

	for _, seed := range [][]byte{
		nil,
		{},
		[]byte(legacyJSONNull),
		[]byte(nullValue),
		[]byte(`{"ID":1,"Name":"alice"}`),
		[]byte(`{}`),
		[]byte(`null `), // 合法 JSON null + 空白：不是精确 legacy 哨兵
		[]byte("not json"),
		{0xff, 0x00, 0x01},
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		// 精确哨兵与 legacy 判定与缓存类型无关地先钉住。
		if got := defaultCache.isLegacyJSONNull([]byte(legacyJSONNull)); !got {
			t.Fatalf("defaultJSON 缓存必须识别 legacy %q", legacyJSONNull)
		}
		if got := customCache.isLegacyJSONNull([]byte(legacyJSONNull)); got {
			t.Fatalf("自定义解码器缓存不得识别 legacy %q", legacyJSONNull)
		}

		val, isNullMarker := defaultCache.decodeEntry("fuzz-key", data)

		if isNullMarker && string(data) != nullValue {
			t.Fatalf("null marker 只认精确哨兵：data=%q marker=true", data)
		}
		if len(data) == 0 {
			if val != nil || isNullMarker {
				t.Fatalf("空字节必须按 miss 处理：val=%v marker=%v", val, isNullMarker)
			}
			cval, cmarker := customCache.decodeEntry("fuzz-key", data)
			if cval != nil || cmarker {
				t.Fatalf("自定义缓存对空字节也必须按 miss 处理：val=%v marker=%v", cval, cmarker)
			}
			return
		}
		if string(data) == nullValue {
			if val != nil || !isNullMarker {
				t.Fatalf("精确哨兵必须命中 null marker：val=%v marker=%v", val, isNullMarker)
			}
			cval, cmarker := customCache.decodeEntry("fuzz-key", data)
			if cval != nil || !cmarker {
				t.Fatalf("自定义缓存也必须识别精确哨兵：val=%v marker=%v", cval, cmarker)
			}
			return
		}

		// 内置 JSON 路径：legacy "null" 按 miss（供回源覆盖自愈）。
		// 注意这里不 return——自定义缓存对同一字节必须走正常反序列化，
		// 「legacy 判定只在 defaultJSON 时生效」由下方断言验证。
		if string(data) == legacyJSONNull {
			if val != nil {
				t.Fatalf("legacy %q 必须按 miss 处理（避免零值伪命中），got %+v", legacyJSONNull, val)
			}
		} else {
			// 其余字节的返回值必须与 json.Unmarshal 成败一致：
			// 成功 → decodeEntry 返回非 nil（即使 JSON 是 "null"/空白变体）；
			// 失败 → 返回 nil miss（损坏条目归一为 miss，#213）。
			var decoded testUser
			jsonErr := json.Unmarshal(data, &decoded)
			if jsonErr == nil {
				if val == nil {
					t.Fatalf("合法 JSON 被当成损坏条目：data=%q", data)
				}
			} else if val != nil {
				t.Fatalf("损坏条目必须按 miss 处理：data=%q jsonErr=%v got %+v", data, jsonErr, val)
			}
		}

		// 自定义解码器路径：只认精确 nullValue 哨兵；其余非空字节必须
		// 正常走 Deserializer（legacy "null" 不生效——精确 "null" 此处也
		// 必须返回非 nil 值）。
		cval, cmarker := customCache.decodeEntry("fuzz-key", data)
		if cval == nil || cmarker {
			t.Fatalf("自定义解码器缓存对非空非哨兵字节应按值返回：data=%q val=%v marker=%v", data, cval, cmarker)
		}
		if cval.ID != len(data) || cval.Name != "custom" {
			t.Fatalf("自定义解码器未被调用：data=%q got=%+v", data, cval)
		}
	})
}
