---
id: ADR-0467
title: "Complete aggregate groups on every driver of a Task"
domain: [pipeline-execution]
status: active
supersedes: []
superseded-by: null
date: 2026-12-30
provenance:
  - "discussion: 2026-12-30 local placement of completing aggregates"
code-anchors:
  - "novarocks/execution/kernel/src/exec/pipeline/builder/compiled.rs (finish_linear_aggregate, place_compiled_aggregate_groups)"
  - "novarocks/execution/kernel/src/exec/operators/compiled_aggregate.rs (AggregationOperatorFactory::requires_local_update_stages)"
  - "novarocks/execution/kernel/src/exec/operators/local_exchange.rs (LocalExchangePartitionSpec, partition_typed_keys)"
  - "novarocks/execution/kernel/src/exec/pipeline/builder/compiled_writer.rs"
---

## 问题

一组数据的行已经全部到达同一个 Task，Task 内由哪个 Driver 完成这一组？多个 Driver 怎样同时分担不同的组？

## 背景与执行事实

聚合节点的 `AggregateGrouping` 说明它输出的是小计还是完整的组。它与函数阶段是两件事。去重一类的聚合可以没有函数，混合聚合中的各个函数也可以处在不同阶段。

| 事实 | 由谁提供 |
|---|---|
| 同一组的行都在一个 Task | FE 为 `Complete` 节点要求的远端分布 |
| 同一组的行都在一个 Driver | 本地交换，远端分布不提供这一点 |
| Task 内有几个 Driver | 输入流水线的实际宽度 |

远端按 `h % T` 选 Task，h 是有类型的规范散列，T 是 Task 数。到达某个 Task 的行，h 对 T 的余数都相同。若本地再用同一个 h 对 Driver 数 D 取余，只有 `D / gcd(T, D)` 路会收到数据。例如 T 和 D 都是 4 时，全部行落在同一路。

普通键、含 MAP 的键和含 VARIANT 的键各有规范化方式。相等的键必须先得到相同的散列，才谈得上选路。

## 考虑过的选项

**汇到一路完成。** 实现最简单，也不需要拆批。组数多时，各组互不相关却只能依次处理。没有分组键时结果只有一行，仍采用这种方式。按设计否决其作为有键聚合的默认做法。

**发送端直接选接收 Driver。** StarRocks 的流水线级分发采用这种做法，能省去接收端的本地分区。发送端因此要知道每个接收 Task 的宽度，并为更多目标保留缓冲。NovaRocks 的计算宽度由 Worker 决定。按成本否决。

**由 FE 规划本地交换。** Trino 在计划中加入本地交换，优化器可以据此合并相邻的分区要求。NovaRocks 的窗口已由 FE 规划本地分区，聚合若照做，要先把各 Task 的实际宽度和本地属性带进聚合计划。待评估。

**多个 Driver 共享一张并发哈希表。** 能省去拆批，但插入、扩容、状态更新和内存归属都要协调。按成本否决。

## 裁决

1. **完整的组在 Task 内多路完成。** `Complete` 节点有分组键且输入多于一路时，按全部分组键做本地哈希交换，每个 Driver 用私有的表完成归自己的组。判断只看分组完整性、键和输入路数，不看函数阶段、键类型或下游算子。没有键，或由本节点补出空分组却不能拆成两段时，汇到一路。
2. **先预聚合再分区，前提是有函数。** 函数全部支持本地两段时，各 Driver 先算小计，再按键交换。没有函数的聚合直接分区去重一次。远端分发前是否预去重由 FE 安排，BE 不推断输入来自哪里。
3. **本地选路独立于远端选路。** 本地交换在规范散列上再做一次 `PartitionHashDomain::DriverV1` 混合，然后取余。含 VARIANT 的键已有独立的打散，不重复混合。各发送端使用同一规则，不混入机器、Task 或 Driver 编号。远端分布和线路格式不变。
4. **本地哈希交换只接受带类型的键。** 聚合与写者共用同一条入口，字典列和 NULL 按逻辑类型处理。
5. **写者宽度跟随计算宽度。** 聚合直接供数给无分区写者时，写者随聚合一起变多。聚合的放置不查看下游是不是写入。

窗口的本地分区由 FE 规划，见 [ADR-0431](ADR-0431-plan-window-partitions-and-local-order-before-binding.md)。聚合完成后的输出流不声明分区或顺序，窗口不能沿用。

## 接受的妥协（诚实记录）

- 每行多一次散列、一次拆批和一次排队。输入块按路数变小，组数很少时这部分开销得不到回报。
- 同一个热点组始终由一个 Driver 处理。组数少于路数时，部分 Driver 空闲，但仍有固定的实例成本。
- 拆批发生在远端传输之后，已经发送的重复小计不会减少。
- 无分区写入可能产生更多、更小的文件。这是让聚合放置不依赖下游所付的代价，写者宽度需要单独的策略。

## 何时重新评估

- 测量显示拆批或排队占完成阶段 CPU 的主要部分，或低基数分组因此明显变慢。
- 写者并行度有了独立于计算宽度的策略。
- FE 掌握各 Task 的计算宽度，可以统一规划聚合和窗口的本地分区。
- 单个热点组成为常见瓶颈，需要在组内并行。
