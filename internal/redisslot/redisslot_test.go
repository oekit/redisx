package redisslot

import "testing"

// CRC16-XMODEM 校验向量（"123456789" → 0x31C3）与 Redis Cluster 公认槽位
// （CLUSTER KEYSLOT foo = 12182、bar = 5061）——三者同时钉住哈希实现与
// %16384 取模。
func TestCRC16AndKnownSlots(t *testing.T) {
	if got := crc16([]byte("123456789")); got != 0x31C3 {
		t.Fatalf("crc16(123456789) = %#x, want 0x31C3", got)
	}
	if got := HashSlot("foo"); got != 12182 {
		t.Fatalf("slot(foo) = %d, want 12182", got)
	}
	if got := HashSlot("bar"); got != 5061 {
		t.Fatalf("slot(bar) = %d, want 5061", got)
	}
}

func TestTagSemantics(t *testing.T) {
	cases := []struct {
		key, want string
	}{
		{"{user1000}.following", "user1000"},
		{"prefix{tag}suffix", "tag"},
		{"foo{bar}{zap}", "bar"}, // 取首个 tag
		{"foo{{bar}}", "{bar"},   // 首 '{' 与其后首 '}'
		{"foo{}bar", ""},         // 空 tag 回退整键
		{"foo{bar", ""},          // 无闭合回退整键
		{"foobar", ""},           // 无 tag
		{"a}b{c", ""},            // '{' 之后无 '}'：无 tag 回退整键
	}
	for _, c := range cases {
		if got := tag(c.key); got != c.want {
			t.Errorf("tag(%q) = %q, want %q", c.key, got, c.want)
		}
	}
}

func TestSameSlot(t *testing.T) {
	if !SameSlot("{user1000}.following", "{user1000}.followers") {
		t.Fatal("same tag must be same slot")
	}
	if SameSlot("foo", "bar") {
		t.Fatal("different tags must differ in slot")
	}
	if !SameSlot("only") {
		t.Fatal("single key trivially same slot")
	}
	if !SameSlot() {
		t.Fatal("empty list is vacuously same-slot (len<2)")
	}
}

// 空 tag（"{}"）与含 '}' 无有效 tag 的键：标签解析回退整键，因此
// gen:{...} 包装后槽位**不等**——这正是 P1-1 需要运行期判定而不是信任
// 字符串构造的原因。
func TestUnmirrorableShapes(t *testing.T) {
	for _, key := range []string{"", "auth{}:u1", "a}b", "x{}{y}"} {
		gen := "gen:{" + key + "}"
		if SameSlot(key, gen) {
			t.Errorf("key %q: gen %q unexpectedly same slot; test premise broken", key, gen)
		}
	}
	// 无 '}' 的键（含不含 '{' 与不平衡 '{'）都能被整键 tag 镜像——
	// 追加的 '}' 使 tag 内容恰为 fullKey 的全字节。
	for _, key := range []string{"svc:user:1", "a{b"} {
		gen := "gen:{" + key + "}"
		if !SameSlot(key, gen) {
			t.Errorf("key %q: gen %q should share slot", key, gen)
		}
	}
	// 带非空 tag 的键由 cache genKey 另构造（gen:{T}:<fullKey>），此处验其同槽。
	if !SameSlot("{tenant}:app:u1", "gen:{tenant}:{tenant}:app:u1") {
		t.Error("tagged gen form must share slot")
	}
}
