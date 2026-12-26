---
id: ADR-0364
title: "Preserve grouping before pruning aggregate order"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0406
    scope: "Rule 3 and moving-frame cost. Keep original calls and allow exact retraction."
    link: "ADR-0406-share-typed-ordering-and-preserve-window-frames.md"
partially-supersedes:
  - id: ADR-0274
    scope: "Rule 1 only. A window aggregate may discard independent ordering keys after validation when the selected overload ignores input order."
    link: "ADR-0274-window-setup-precedes-tracked-batch-output.md"
date: 2026-12-21
provenance:
  - "Discussion: 2026-12-21, Trino 484 aggregate ordering and window input cardinality"
code-anchors:
  - "novarocks/sql/planner/src/analyzer/resolve_expr.rs (resolve_aggregate_function_call_with_order)"
  - "novarocks/sql/planner/src/planner/logical/build/window.rs (build_groups)"
  - "novarocks/scalar/functions/src/aggregate_maintenance.rs (AggregateSemantics)"
  - "novarocks/sql/planner/src/agg_mergeability.rs (scalar_aggregate_mergeability)"
---

## 问题

一个聚合重载可以忽略输入顺序时，规划器能删掉哪些表达式？怎样保留查询行数、修饰词诊断和分布式执行的正确性？

## 背景与执行事实

考虑两行输入 `(VALUES 1, 2) t(x)`。表达式 `bitwise_xor_agg(1 ORDER BY sum(x)) OVER ()` 的内层 `sum(x)` 使当前查询形成一个全局组。窗口只收到一行，结果为 1。省略调用内排序后，原查询没有普通聚合，窗口收到两行，结果为两个 0。两种执行都无需为异或重排实参。

`OVER` 内的排序决定哪些行进入每一帧。调用内排序决定帧内聚合接收各行的次序。两种排序可以共享列，但只有实际值实参参与聚合的 DISTINCT。普通分组聚合还要求 DISTINCT 调用的排序项出现在实参中。Trino 484 对窗口中的无序聚合允许独立的调用排序项。

## 考虑过的选项

- **设计否决**。在提取分组依赖之前删去排序，既可能改变行数，也会隐藏嵌套窗口或不可排序的类型。
- **成本否决**。保留所有排序列直到执行，要求无序聚合为无用的列付出投影、传输和帧内排序的代价。
- **设计否决**。把无序、可反转和可合并视为同一个属性，无法表达去重需要的跨分片状态，也无法保证反转后的 NULL 位置、错误与当前行的对应关系。

## 裁决

1. **先分析原调用**。以当前查询作用域为界发现普通聚合，包括窗口实参、函数内排序、分区、窗口排序和两端偏移。保留分组语义。按已解析调用检查 FILTER、嵌套窗口和显式空值修饰，校验可排序性和该调用位置的 DISTINCT 限制。
2. **按已选重载裁剪通道**。只有已知忽略输入顺序的重载才丢弃调用排序。保留仍需的分组值、逻辑实参、去重和窗口帧。ADR-0274 对需保留顺序的窗口聚合及受计量输出的规则继续有效。
3. **独立判断窗口等价性**。只对有等价依据的已绑定调用反转后缀帧，同时翻转排序方向、NULL 位置和帧边界，并重新绑定对应函数。其他调用按原方向执行。
4. **独立判断阶段能力**。普通拆分和混合 DISTINCT 拆分都逐个检查跨阶段调用。即使能表示中间类型，也需要所选重载允许相应的更新和合并。部分状态代表实际贡献，校验和中的 SQL NULL 有贡献，空输入没有贡献。

## 接受的妥协

在分析和逻辑计划阶段需要保留比最终物理调用更多的表达式信息。移动帧若缺少已证明的撤回运算，起点变化时可以重新计算帧内贡献，最坏成本随各帧长度之和增长。

## 何时重新评估

新增可撤回状态、可安全反转的窗口调用或需保序的新聚合时，分别给出包含重复行、NULL、对等行和错误的等价性依据。若要提前删除排序表达式，先证明该阶段已独立保存当前查询的分组和分析结果。
