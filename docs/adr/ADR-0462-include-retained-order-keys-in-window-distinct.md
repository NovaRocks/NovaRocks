---
id: ADR-0462
title: "Include retained ordering keys in window DISTINCT identity"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0274
    scope: "Rule 1 only. Ordered DISTINCT windows accept independent ordering keys and include retained keys in frame identity."
    link: "ADR-0274-window-setup-precedes-tracked-batch-output.md"
date: 2026-12-30
provenance:
  - "Discussion: 2026-12-30, Trino 484 ordered DISTINCT windows"
code-anchors:
  - "novarocks/sql/planner/src/analyzer/resolve_expr.rs (extract_function_order_by)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_array_owner.rs (admit_known_array_profile)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_window_adapter_tracked.rs (admit_known_frame_modifiers)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_window_adapter_tracked/stream.rs"
---

## 问题

当有序窗口聚合的值相同、排序键不同时，应保留哪些输入？Trino 484 对 `('b',2), ('b',1), ('b',1)` 按第二列排序，窗口去重后得到两个 b。普通分组在分析时拒绝同一个独立排序键。

## 决策

1. 分析器只对普通分组检查排序表达式是否出现在 DISTINCT 实参中。两种语境都检查名字、类型、分组依赖和嵌套限制。沿用 [ADR-0364](ADR-0364-preserve-grouping-before-pruning-aggregate-order.md) 按重载删除无关排序。
2. 窗口对帧排除后留下的行按逻辑实参和保留的函数排序值一起判重。OVER 的排序只定位帧。键相同时保留当前帧中最早的真实行，代表离开后从剩余行取值。按函数顺序排列这些位置，原逻辑实参只交给聚合一次。LISTAGG 的分隔符和溢出选项仍是原调用的实参。
3. ARRAY_AGG 在窗口选行时可以比较标量以及 ARRAY、ROW 和 MAP 值中的 JSON。按规范身份判等，用原始表示输出。JSON 不能作为排序键。普通分组的状态及合并能力不变。

## 后果

两个等值元素可以占用两个输出位置。先按值去重会丢掉其中一个，把 OVER 排序列也纳入键又会多留行。复用现有整分区和分段读者、内存计量与输出预算。无需新增配置或修改执行协议。B9 在同一帧中分别核对保留和删除调用排序的重载，并检查跨分片的输入。

## 依据

Trino 484 的 [WindowFunctionDefinition](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/operator/WindowFunctionDefinition.java) 与 [LocalExecutionPlanner](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/sql/planner/LocalExecutionPlanner.java)，以及 [窗口契约用例](../../tests/sql/correctness/analytic/sql/b9_window_contract.sql)。
