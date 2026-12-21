# API 兼容策略与生命周期分级

> 口径单源见 oekit/matrix-tools/docs/api-lifecycle-guide.md
> （三档分级、breaking 定义、since 复算公式、嵌套模块边界与 symbols remove 纪律）；
> 本文件是其在本仓的实例化，字段语义以单源口径书为准。

> 写给两拨人：**消费方开发者**——升级 redisx 前想知道「哪个包敢随便升、哪个
> 要读 CHANGELOG」；**改本仓的 AI 代理与维护者**——改代码前先知道「这个级别
> 允许我改什么」。
>
> 本文件是 `api-lifecycle.yaml` 的**口径书**：分级的语义在这里定义，清单登记
> 事实，机器门禁保证两边不漂。

## 三档分级

| 级别 | 承诺什么 | 消费方该怎么用 |
|---|---|---|
| **Stable** | 同一 minor 线内只允许 additive（新增导出符号、新增方法且给零值默认实现、新增错误值）；跨 minor 需要破坏性变更时，先走降级流程（降为 Experimental + 公告）再改 | 可以直接升级；升 minor 时读 CHANGELOG 的 BREAKING 段 |
| **Experimental** | 可随时改、删、拆，不承诺任何兼容；升级风险自负 | 锁版本；用到就包一层自己的适配层 |
| **Deprecated** | 本身仍按 Stable 兼容，但必须给替代符号与迁移路径；删除只发生在 minor 版本边界，且 CHANGELOG 必须带 BREAKING 段 | 立刻迁到 replacement，别等删 |

**降级是承诺的兑现方式，不是违约**：一个 Stable 包要改坏行为时，正确做法是先
降为 Experimental 并在 CHANGELOG 公告，而不是直接改——直接改才是违约。

## 什么算 breaking

```
breaking = 改已有导出符号的签名 / 改可观测语义 / 改默认值 / 删导出符号
```

不算 breaking 的（additive 允许）：

- 新增导出符号、新增方法（且新方法给零值默认实现，零值调用方不受影响）；
- 新增错误值（调用方按 `errors.Is` 判定，未识别的错误值走默认分支）；
- 内部实现替换（等价、不改变可观测行为的重写）与性能优化；
- 向文档已声明语义收敛的 bug 修复（fail-fast 收口到既有构造期契约、修复
  TOCTOU/假放行等正确性缺陷）。

算 breaking 的：

- 已有导出符号改签名（哪怕参数可选化）；
- 改可观测语义（错误分类、返回哨兵、键形态、降级路径、告警路由等）；
- 删导出符号；
- 改默认值（调用方不传就走的那个值——默认值是对外承诺的一部分）。

## 本仓承诺

本仓无嵌套模块（仅根 `go.mod`），生产包共 8 个，清单全覆盖。
下表 `since` 列即**承诺起点**（当前级别承诺自哪一版起生效），与
`api-lifecycle.yaml` 逐行严格一致（`--check-compat-doc` 门禁核对）：

| 包 | 级别 | since | 说明 |
|---|---|---|---|
| `.`（包名 `redisx`） | Stable | v0.18.0 | Redis 客户端封装根包：同一 minor 线内只 additive |
| `cache` | Stable | v0.25.0 | Redis 缓存组件：同一 minor 线内只 additive（v0.25.0 BREAKING 删 #258 legacy "null" 兼容路径） |
| `distlock` | Stable | v0.25.0 | 分布式锁组件：同一 minor 线内只 additive（v0.25.0 BREAKING 统一空前缀语义 `WithPrefix("")` = 无前缀） |
| `kv` | Experimental | v0.21.0 | 后端中立 KV 门面（本地/Redis 双后端），零生产下游，不承诺兼容 |
| `ratelimit` | Experimental | v0.16.0 | 限流 + 本地降级桶，零生产下游，不承诺兼容 |
| `internal/ctxerr` | Experimental | v0.15.0 | internal 错误分类单源，外部不可 import |
| `internal/keyedlock` | Experimental | v0.18.0 | internal 条带锁单源，外部不可 import |
| `internal/redisslot` | Experimental | v0.18.0 | internal Cluster slot 实算单源，外部不可 import |
| `internal/ttl` | Experimental | v0.18.0 | internal ttlMillis 单源，外部不可 import |

本波无 Deprecated 包，也无已标 `// Deprecated:` 的导出符号，`symbols` 段留空。
后续符号退役按四件套登记（`since` / `remove` / `reason` / `replacement`），
`remove` 到期未删即门禁红。

## 分级依据（2026-12-09 实测）

定级不靠拍脑袋，逐包核两把尺：**实测下游消费方** + **历史 breaking**。

消费方口径：`/Users/zhangyi/XiaomiMiMoProjects/oekit` 下除 `redisx` 自身外的
全部 git 仓，逐仓扫 HEAD 源码里 `github.com/oekit/redisx` 及其子包的 Go import
（伞仓 `oekit/matrix.go` 的 BOM 元数据字符串不算 import）；「仓数 + import
文件数」均写入 `api-lifecycle.yaml` 的 `reason`，测试文件单列。`since` 逐包按
口径书第二节单一公式复算（最后已公告 breaking 的下一发布版；从无 breaking 则
取首次落地发布版）。

- **根包 `.`**：1 个消费仓 / 2 个生产 import 文件（`oekit/data`：redisx/shell.go、
  twolevel/bus.go）。破坏史：v0.11.0 Pipeline 返回类型、v0.14.0 `Close(ctx)`
  签名 + 幂等、v0.16.0 删 Batch/NewBatch、v0.17.0 GetDelCompat 全链删除
  （命令面假定 Redis >= 6.2）为最后已公告 breaking；v0.18.0 根包面属 fail-fast
  契约收敛修复，v0.19.0/v0.20.0 additive。⇒ 承诺自 **v0.18.0**（最后 breaking
  的下一发布版）起算。
- **cache**：1 个消费仓 / 2 个生产 import 文件（`oekit/data`：rediscache/）。
  v0.16.11–v0.17.0 为深度审计收敛修复（gen 键旧形态随 TTL 自然过期并附升级
  说明）；v0.18.0 BREAKING（Cluster/Ring 不可镜像形态自动降级 + Warn，单机/
  哨兵/主从不变）；v0.19.0 additive；v0.25.0 BREAKING（删除 #258 legacy
  "null" 升级兼容路径：移除 `isLegacyJSONNull`/`defaultJSON`，内置 JSON 下
  精确 `"null"` 恢复标准 `json.Unmarshal` 语义，不再特判为 miss）。⇒ 承诺自
  **v0.25.0** 起算。
- **distlock**：1 个消费仓 / 1 个生产 import 文件（`oekit/data`：distlock/shell.go）。
  v0.15.0 契约单源（无签名级破坏）、v0.17.0 Semaphore 会话纪元、v0.18.0
  Cluster 收口；v0.19.0 显式 additive（默认行为不变）；v0.25.0 BREAKING
  （统一空前缀语义：`WithPrefix("")` 表示无前缀、产出 `<key>`，与
  `WithSemaphorePrefix` 一致，不再产出历史 `:key`）。⇒ 承诺自 **v0.25.0**
  起算。
- **kv**：oekit 工作区生产消费 0 仓 / 0 文件（redisx#377 新落地）⇒ **Experimental**，
  `since` 记首次落地发布版 v0.21.0。
- **ratelimit**：oekit 工作区直接消费 0 仓 / 0 文件 ⇒ **Experimental**；最后
  已公告 breaking 为 v0.15.0（#168 构造期 nil store 校验），下一发布版
  v0.16.0，`since` 记 v0.16.0。
- **internal/***（ctxerr / keyedlock / redisslot / ttl）：`internal/` 包编译期
  即禁止模块外 import，外部消费方恒为 0 ⇒ **Experimental**；`since` 取各自
  首次落地发布版（ctxerr v0.15.0，keyedlock / redisslot / ttl v0.18.0）。

> 口径边界：本表只统计 oekit 工作区内可复算的 Go import。矩阵外的下游若出现，
> 应先把该仓纳入同一口径统计，再按「有真实下游 + 接口面定型」评估晋升，而不是
> 凭感知把 Experimental 提前写成 Stable。

## 门禁怎么跑

```bash
# 判据脚本住治理仓 matrix-tools；本仓 data/matrix_tools_ref 钉不可变 SHA
python3 <matrix-tools>/scripts/api_lifecycle_gate.py --repo . --check-compat-doc
```

本仓 CI 的 `api-lifecycle` job 按 `data/matrix_tools_ref` 声明的 40 位 commit
SHA 取判据脚本（不按分支名取源），再跑门禁（含 `--check-compat-doc`，核对本
文件承诺表与 `api-lifecycle.yaml` 的 level / since 逐行一致）+ 门禁自测。判据
覆盖三面：清单 ↔ 包注释 `// 生命周期: <级别>` 标记 ↔ 全部生产包目录，双向判
差；新增包不登记、标记缺失/重复/与清单不一致、since 形态非法、reason 为空都
会判红。

## 新增/变更包的纪律

- 新增生产包 ⇒ 同步登记 `api-lifecycle.yaml` + 在 package doc 紧邻 `package`
  声明前的注释块加且仅加一行 `// 生命周期: <级别>`；
- 改 Stable 包的导出签名或可观测语义 ⇒ 先按降级流程处理（降 Experimental +
  CHANGELOG 公告），或把变更攒到下一个 minor 并在 CHANGELOG 写 BREAKING；
- 删包 ⇒ 同步删清单登记（门禁会报幽灵登记）。
