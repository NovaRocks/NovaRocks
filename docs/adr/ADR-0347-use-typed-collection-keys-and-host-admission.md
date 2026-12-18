---
id: ADR-0347
title: "Use typed collection keys and host admission for array union"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
date: 2026-12-18
provenance:
  - "discussion: 2026-12-17 collection key semantics and array union memory policy"
code-anchors:
  - "novarocks/scalar/functions/src/signature/nested.rs (NestedOperation)"
  - "novarocks/scalar/value-arrays/src/hash_eq/key.rs (PreparedKeyOperations)"
  - "novarocks/scalar/collection-functions/src/relation.rs (SetOperation)"
---

## 问题

集合标量如何在构造、去重和查找时识别复合键，并决定一次并集能否写出？

## 背景与执行事实

[ADR-0265](ADR-0265-row-declarations-and-canonical-map-keys.md) 确立 ROW 字段与 MAP 键身份，
[ADR-0333](ADR-0333-bind-nested-operations-and-call-protocols-per-overload.md) 要求由选定重载声明操作。
同一个 ROW 可以同时含 JSON 和 VARIANT。两列都能用二进制布局保存，但前者需要规范化，后者需要 VARIANT 的值关系。
一个键的哈希、冲突比较和嵌套 MAP 的键匹配都要使用完整的类型声明。

| 操作 | 判定与输出 |
| --- | --- |
| `CollectionIndex` | 以 IDENTICAL 核实哈希命中，保留首次位置。并集只保留一个 NULL，直方图跳过 NULL。 |
| 条目构造 | 按位置读取两个字段。拒绝空条目与顶层 NULL 键，保留复合键内部的 NULL。单值构造检查重复，多值构造按输入次序累积值。 |
| `MapEqual` | 查找沿相等比较。键内的 NULL 可使比较不确定，不能用构造时的身份判定代替。 |
| 键值投影 | 对没有既定排序的键使用原位置，使两次投影仍能逐项配对。 |

## 考虑过的选项

- **按载体字节比较（设计否决）**。能共用二进制快路径，但同一值可能有多种编码，哈希与查找会分歧。
- **模拟 JVM 块大小（设计否决）**。Trino 484 的通用并集检查 BlockBuilder 增量，专用 BIGINT 路径没有同一限制。
  JSON 词法和 VARIANT 小数的存储宽度能改变结果。NovaRocks 的已绑定值不能恢复 Java 的构造历史。
  换成 Arrow 字节阈值同样会引入与原语义无关的拒绝。
- **类型化操作与原宿主准入（采用）**。索引按原列位置引用，结果与临时分配沿同一调用受控。

## 裁决

1. **按操作授权**。首次选择、指定重载与冻结准备核对相同的键域。由 `PreparedKeyOperations` 递归组合叶子操作。
   需要 JSON 暂存的比较关闭广播和选行复用。纯复制按原资格执行。排序、普通 MAP 构造和聚合各自声明能力。
2. **按真实分配准入**。并集遵循 [ADR-0266](ADR-0266-array-scalar-overloads-and-host-admission.md)。
   索引、规范化、复制和写出向原宿主申请，按原控制检查取消。资源拒绝和表示失败保留整次失败，TRY 仅捕获行错误。
   由输入和展开元素数明确决定的组合与窗口上限仍按函数语义检查。

## 接受的妥协（诚实记录）

Trino 484 通用路径对单个 VARCHAR 另计 5 字节。4,194,299 字节的 ASCII 载荷恰好达到 4 MiB，
增加一字节会触发 `EXCEEDED_FUNCTION_MEMORY_LIMIT`，TRY 也无法捕获。NovaRocks 在预算与表示允许时两者均可成功，
也可能因真实资源不足更早失败。复合键按需规范化会产生额外暂存，且无法沿用所有广播优化。

## 何时重新评估

若上游改用与表示无关的明确限制，重新比对通用和专用路径。若新增键类型或需要跨批持有键，
先验证同一键的哈希、碰撞比较、嵌套查找与存储寿命。若要恢复 JSON 广播，须能证明原调用的暂存归属和控制不变。
