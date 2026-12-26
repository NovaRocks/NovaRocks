---
id: ADR-0402
title: "Separate public HyperLogLog values from aggregate state"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
related: [ADR-0309, ADR-0364]
date: 2026-12-26
provenance:
  - "TRC-11-19, Trino 484 public sketch interoperability and selected overloads"
code-anchors:
  - "novarocks/scalar/types/src/logical.rs (ValueLogicalType)"
  - "novarocks/scalar/functions/src/aggregate_values/public_hll.rs (PublicHll)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_public_hll.rs (STATE_FORMAT)"
  - "novarocks/scalar/digest-functions/src/lib.rs (DigestFunctions)"
---

## 问题

每天的用户去重摘要怎样存入 Iceberg，在另一次查询中由 Trino 或 NovaRocks 继续合并？如何保证分组、分布式执行和窗口使用同一种公开值？

## 背景与执行事实

按日保存不同用户数会丢失重叠关系。第一天有用户 7，第二天有用户 7 和 11。相加得到 3，合并两个摘要后得到 2。Trino 484 为此公开 HyperLogLog 类型和显式 VARBINARY 转换。分布式聚合还要区分空组和有值的空摘要。两个状态的估计分别为 NULL 和 0。

## 考虑过的选项

复用私有去重状态可以减少编码工作，但会把内部精度、重载标记和执行版本暴露到持久数据中。把所有二进制值当作摘要会使无关的二进制列也能绑定合并操作。提前在 CAST 中解码会使损坏字节的显式往返失败，改变 TRY_CAST 的行为。

## 裁决

1. 在 SQL、冻结类型、常量池和根结果中保留独立的 HyperLogLog 身份。仅显式转换可以跨越 VARBINARY 边界。Iceberg 按标准 Binary 存储。摘要不提供相等比较和排序。
2. 公开值的哈希、桶数和稀疏及稠密布局遵循 Trino 484 使用的 Airlift 格式。显式转换保持原字节。标量只在选中的行上解码，格式错误按 Trino 的内部错误呈现。聚合合并时区分公开输入错误、受损的内部状态和宿主资源错误。
3. 每个聚合重载决定输入哈希和输出类型。分组和窗口共享该身份，按 [ADR-0364](ADR-0364-preserve-grouping-before-pruning-aggregate-order.md) 处理调用内排序。阶段间交换用带标记的状态保留是否收到贡献，按 [ADR-0309](ADR-0309-scope-native-execution-formats-to-the-release.md) 在同一发行版本内解释。每帧发射独立的公开结果。

## 接受的妥协

读取摘要时需要检查外来字节并按预算分配状态。移动帧丢弃旧行时可能需要重新构建摘要。持久化要显式转换，用户需确保各天使用一致的输入类型和兼容精度。

## 何时重新评估

引入另一种摘要、变更公开字节格式或引入可撤销的窗口状态时，重新验证重载选择、历史样本的跨引擎续写以及已交付窗口结果的独立性。
