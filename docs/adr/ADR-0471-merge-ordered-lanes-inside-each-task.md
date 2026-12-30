---
id: ADR-0471
title: "Merge ordered lanes inside each task before any ordered exchange"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - {id: ADR-0162, link: "ADR-0162-in-memory-query-execution-boundary.md", scope: "Gathering the whole working set of a global sort in one process."}
date: 2026-12-31
provenance:
  - "discussion: 2026-12-30 parallel global ordering, aligned with Trino 484 distributed-sort"
related: [ADR-0361, ADR-0365, ADR-0420, ADR-0427, ADR-0431, ADR-0459, ADR-0460, ADR-0463, ADR-0467, ADR-0470]
code-anchors:
  - "novarocks/sql/planner/src/planner/distributed/build/contract_lowering.rs (lower_global_sort, lower_topn)"
  - "novarocks/sql/planner/src/optimizer/window_order.rs"
  - "novarocks/execution/physical-plan/src/plan.rs (LocalExchange, SortMode)"
  - "novarocks/execution/kernel/src/exec/operators/local_ordered_merge.rs (LocalOrderedMerge)"
---

## 问题

一个查询需要全局有序的结果时，排序工作怎样分摊到各 Worker 和 Task 内的各路 driver，又由谁把它们合成一条有序流？

## 背景与执行事实

- 全局排序若先把输入集中到一个实例，比较、键编码和内存都落在一个 driver 上。
- 跨 Task 的有序交换已经能按键归并，每个来源发送一条有序流（ADR-0459 的有序交换归并）。它的成本随来源数增长，每路都要授信、保留必要的队首并确认结束。
- Task 内的排序算子按 driver 独立工作。没有本地归并时，多路排序的结果只能在发送前重新汇到一路排序。
- 窗口、行模式和取前若干行也需要同一种全局顺序，过去各自安排集中和补排。
- Trino 484 用 `distributed-sort` 和 `distributed_sort` 控制全排是否分摊，默认开启。它在 Task 内部分排序后用 Local Merge 合成一条流，再由远端归并。

## 考虑过的选项

- **每路 driver 直接远发，由目的端归并所有路，成本否决。** 省掉一次本地归并，但远端的必要队首和发送状态会随所有路数之和增长。
- **把各路内部的排序游标交给一个 driver 归并，设计否决。** 段间归并和候选的最后排序会全部落到读取方，并行只剩下键编码。
- **按估算代价选择集中或分摊，成本否决。** 并行缩短的是时间而不是总工作量，按总工作量比较会偏向集中。规则由开关决定，结果可以预期。
- **BE 根据本机宽度自行插入归并，设计否决。** 计划、费用和诊断会与实际执行不符，次序的证明也会分散到运行时。
- **FE 显式放置分发与归并，BE 只绑定宽度，采用。**

## 裁决

1. **开关决定分摊，已有顺序优先复用。** 需要新建全局顺序时，`distributed_sort` 开启则各实例先排序再按键归并集中，关闭则先集中再以单路排序。输入已满足顺序时两者都不再排序。`use_partial_topn` 独立控制取前若干行的候选并行。
2. **顺序有三种范围。** 整个实例的一条流、按哈希分区的每路，以及没有分布关系的每路。只有实例流可以进入有序交换。每路有序不能当成实例有序使用。
3. **本地动作由 FE 写进计划。** `BatchesToLanes` 把一条无序流按整批分给各路。`MergeLanes` 按键把各路合成一条实例流，可以带取行上界。宽度为一时两者都直通，这是节点的固定含义，不另带条件。BE 不增加或改换交换动作。
4. **每路独立收尾后交出有序批。** 段间归并和候选排序在生产方的 driver 上完成。归并方只比较各路当前批的键，并连续复制获胜的区间。
5. **每路按均分的水位等待。** 本地交换的缓冲上限按路数均分。未超过水位时可以放入一整批，放入后即使越过也不拒绝。一路满了不影响另一路，缺队首的来源总能继续交付。
6. **缺一路就不能交行。** 某路没有队首又没有结束时，不能断定下一行。异常退出不会被当成正常结束，否则会丢掉这一路的行。
7. **页只在物理页界、取够或全部结束时封口。** 等待下一批不会产生短页。只有下游能提前结束时才先交出已确认的行。
8. **窗口和行模式使用同一套规则。** 没有有效分区键但需要次序时，它们向输入要求全局流。同层窗口共用最长的兼容次序，并如实报告保留下来的次序。

## 接受的妥协（诚实记录）

- 小输入也会支付本地交接的成本。需要时可以按会话或语句关闭 `distributed_sort`。
- 不为全排增加远端轮转。Worker 之间的数据倾斜仍可能决定完成时间，Trino 会多做一次轮转来缓解。
- 排序仍在内存中完成，不溢出到磁盘。分摊只让全排的工作集落到各个 Worker，单个 Worker 分到的数据超过限额时仍然失败。
- 空闲路的水位不能借给快的一路，活跃的批和页随路数增加，宽表可能在排序和归并时各组一次页。
- 同一实例内最后的比较和组页仍是单路，可能成为吞吐上限。
- 没有分区键的窗口先在各处排序再归并集中，这一点与 Trino 不同，更接近 StarRocks、Doris 和 DataFusion。外层次序不同时要再排一次。

## 何时重新评估

- 测量表明单路归并成为瓶颈时，比较按键范围划分的并行归并。
- 出现持续的 Worker 倾斜时，重新比较全排前的远端轮转。
- 引入 Task 级重试时，重新判断有序流能否在各阶段并发执行。
- 排序可以溢出到磁盘时，重新核对每路收尾和水位的分工。
