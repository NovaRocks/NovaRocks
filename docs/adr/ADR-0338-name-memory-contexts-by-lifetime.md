---
id: ADR-0338
title: "Name memory contexts by lifetime and responsibility"
domain: [architecture-vocabulary, memory-governance]
status: active
supersedes: []
superseded-by: null
date: 2026-12-17
provenance:
  - "discussion: 2026-12-16 Worker memory context ownership and thread binding"
code-anchors:
  - "novarocks/resource/memory/src/query_pool/scope.rs (MemoryTrackingContext, MemoryContextGuard, MemoryTrackingObservation)"
  - "novarocks/resource/memory/src/query_pool/growth.rs (MemoryGrowth)"
  - "novarocks/execution/kernel/src/runtime/query_memory.rs (OperatorMemoryContext)"
---

## 问题

算子跨轮保留一张哈希表，下一轮可能换线程执行。接口如何表明哪些对象可以跨轮持有，哪些必须在本线程退出，以及哪些只能读取统计？

## 背景与执行事实

同一查询的 Task 与共享结构各有自己的记账上下文。算子第一次需要独立归属时才创建子上下文。
一次扩容可能跨轮保留增长余额，每次实际分配只在同步调用期间绑定线程。线程退出本轮后，哈希表仍由原上下文记账。
执行结束后，测量行还要读取实例峰值。这些寿命分别由所有权、借用和被动引用决定。

## 考虑过的选项

- **依职责命名（采用）。** 沿用 Trino 484 的 `MemoryTrackingContext` 和算子上下文用语，按 Rust 的析构语义为临时绑定使用 `Guard`。
- **把旧名 `MemoryScope` 转给线程守卫（设计否决）。** 历史代码用该名指可克隆的持有者。复用它会让同一名称在新旧接口中表达相反的持有能力。
- **照搬 Trino 的本地与聚合两层接口（设计否决）。** 这里由同一棵树记录直接用量和子树汇总。单次扩容结束只退未用余额，已分配存储仍由实际持有者释放。两层名称无法说明这项区别。

## 裁决

沿用 [ADR-0297](ADR-0297-name-engine-concepts-by-responsibility.md) 的职责命名原则。记账层级与增长规则分别见 [ADR-0318](ADR-0318-account-worker-memory-by-trino-query-hierarchy.md) 和 [ADR-0337](ADR-0337-account-query-growth-before-allocation.md)。

| 调用方需要的能力 | 类型与规则 |
|---|---|
| 跨轮持有记账对象 | `MemoryTrackingContext` 可克隆。用 `open_peer` 开同级，用 `open_child` 开子级。持有或返回该对象的接口使用 `context`。 |
| 临时绑定线程 | `MemoryContextGuard<'a>` 借用上下文，保管本轮增长游标，析构时恢复原绑定。异步操作每次轮询重新绑定。 |
| 读取统计 | `MemoryTrackingObservation` 只保留计数记录，不延长原上下文寿命。 |
| 取得算子实例的记账对象 | `OperatorMemoryContext` 按需创建一次子上下文，保留原开立结果。 |
| 登记一次增长 | `MemoryGrowth` 持有待抵扣余额，实际分配只抵扣一次，析构时退余。 |

## 接受的妥协（诚实记录）

跨包名称变长，内部调用方需要同步迁移。历史资料里的 `MemoryScope` 始终指长期持有者，
`ActiveMemoryScope` 指线程守卫。两者均不保留别名。其他模块描述同步范围的 `scope` 和值数组的 `Growth` 继续使用各自的含义。

## 何时重新评估

若直接用量与子树汇总开始由两个可独立关闭的对象持有，重新评估拆分接口。
若引入能跨线程移交的绑定或可主动控制资源的观测接口，先明确移交、恢复与释放责任，再为新能力命名。
