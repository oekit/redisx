// Package redisslot 复刻 Redis Cluster 的 hash slot 计算（CRC16-XMODEM %
// 16384）与 hash-tag 语义，供本仓在**不依赖真实集群**的前提下判定「两个键
// 是否同 slot」。
//
// 为什么需要它（v0.18.0 深度审计 P1-1）：守卫族脚本/命令要原子访问「条目键
// + 世代键」或「ZSET + owner hash」两个键，Cluster 要求全部键同 slot。此前
// 由 genKey/semaphoreOwnerKey 的字符串构造**声称**同 slot，但对病态键形态
// （空 tag "{}"、含 '}' 无有效 tag、不平衡 '{'）并不成立——服务端直接
// CROSSSLOT，连读路径都不可用（v0.16 命中单 GET 尚可工作）。本包把「同
// slot」从注释承诺变成运行期可验证事实：构造键后实算槽位，不等则走降级/
// 报错路径。
//
// 语义与 Redis/go-redis 逐项对齐：
//   - 取**首个** '{' 与其后**首个** '}' 之间的内容为 tag；空内容（"{}"）与
//     无闭合视为无 tag，回退整键哈希（Redis cluster spec 原文行为）；
//   - slot = CRC16-XMODEM(key 或 tag 字节) % 16384。
package redisslot

import (
	"strings"

	"github.com/redis/go-redis/v9"
)

// SlotCount 是 Redis Cluster 的槽总数。
const SlotCount = 16384

// crc16 是 CRC16-XMODEM（多项式 0x1021，初值 0，无反射无终异或）——
// Redis Cluster 规范指定的哈希。
func crc16(data []byte) uint16 {
	var crc uint16
	for _, b := range data {
		crc ^= uint16(b) << 8
		for i := 0; i < 8; i++ {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}

// tag 返回 key 的 hash-tag 内容（非空）；无 tag 或空 tag（"{}"）返回 ""。
func tag(key string) string {
	i := strings.IndexByte(key, '{')
	if i < 0 {
		return ""
	}
	j := strings.IndexByte(key[i+1:], '}')
	if j <= 0 { // 无闭合（-1）或空 tag（0）都回退整键哈希
		return ""
	}
	return key[i+1 : i+1+j]
}

// HashSlot 返回 key 的 Cluster slot（[0, 16384)）。
func HashSlot(key string) int {
	if t := tag(key); t != "" {
		return int(crc16([]byte(t))) % SlotCount
	}
	return int(crc16([]byte(key))) % SlotCount
}

// SameSlot 判定全部键是否同 slot（len<2 恒真：无可比对象）。
func SameSlot(keys ...string) bool {
	if len(keys) < 2 {
		return true
	}
	s := HashSlot(keys[0])
	for _, k := range keys[1:] {
		if HashSlot(k) != s {
			return false
		}
	}
	return true
}

// IsSharded 判定客户端是否为分片形态（Cluster / Ring）：只有分片形态才
// 受「多键同 slot/同分片」约束，单机/哨兵/主从不受影响。
//
// Ring 的键→分片映射是客户端一致性哈希（与 CRC16 槽位不是同一套），本包
// 无法用槽位等价证明 Ring 同分片；对 Ring 一律返回 true（保守：按分片形态
// 处理，宁可降级/报错也不静默跨分片）。调用方若确认部署是单分片 Ring，
// 可自行放宽（当前仓内无以 Ring 为部署目标的场景）。
func IsSharded(client redis.UniversalClient) bool {
	switch client.(type) {
	case *redis.ClusterClient:
		return true
	case *redis.Ring:
		return true
	default:
		return false
	}
}
