---
id: ADR-0377
title: "Qualify automatic broadcast by grounded build size and cost each exchange once"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0388
    scope: "Ruling 1, for NDV only: grounded rows may rest on an NDV measured on an earlier snapshot."
    link: "ADR-0388-reuse-each-columns-nearest-ndv-sketch.md"
date: 2026-12-23
provenance:
  - "discussion: 2026-12-23 Join distribution, column widths and replica costs"
code-anchors:
  - "novarocks/connector/types/src/statistics_facts.rs (StatisticsSummaryColumnType::estimate_column_size)"
  - "novarocks/sql/planner/src/optimizer/statistics.rs (GroundedRows, Statistics::avg_row_size)"
  - "novarocks/sql/planner/src/optimizer/stats.rs (ScalarJoinConditionEstimate::grounded_rows)"
  - "novarocks/sql/planner/src/optimizer/search/distribution.rs (candidates, retain_candidates)"
  - "novarocks/sql/planner/src/optimizer/cost.rs (estimate_hash_join_cost, estimate_distribution_cost_estimate)"
---

## 问题

优化器用什么统计判断哈希连接能否自动广播，又怎样比较广播、重分区和复用现有分区的代价？

## 背景与执行事实

广播给每个接收端一份构建输入。估算一次连接要区分三个量。

| 量 | 使用方 | 计算口径 |
|---|---|---|
| 单份构建输入的有据大小 | 自动广播资格 | 有据行数乘以实际输出行宽 |
| 估算输入大小 | Exchange | 估算行数乘以同一行宽，再按目标分布计份数 |
| 哈希表内存 | Join | 在估算输入之上计入装载率、索引和构建份数 |

行数估算允许默认选择率。若过滤器的默认选择率是 0.1，用它推断原表可以缩小到十分之一再广播，可能让超过上限的输入被自动广播。反过来，若只要有一项未知就放弃全部过滤效果，另一个有取值范围或不同值数支持的条件也失去了作用。

一个逻辑连接可以有多种物理写法，包括左右交换、保留侧变化和私有连接键投影。子计划已经提供的分区按 [ADR-0370](ADR-0370-report-actual-partitions-and-bind-equivalent-join-keys.md) 判断，连接两侧可能只需补一条 Exchange。

## 考虑过的选项

- **直接拿代价估算与上限比较，设计否决。** 只存一个行数最简单，但占位行数和默认选择率都能让未知大小的输入获准广播，缺少统计时还会改变构建方向。
- **按节点内存预算和集群传输预算再次否决广播，设计否决。** 它能提前挡住部分昂贵计划，却把拓扑规模和单份输入的资格绑在一起。哈希表估算无法保证运行时峰值，多副本的工作已经参与选优。
- **只接受实测解码宽度，成本否决。** 这能避免高压缩比造成的低估。Iceberg 文件统计没有解码后的内存宽度，额外读取会增加规划开销，直接拒绝又会使包含字符串的小维表普遍失去资格。采用 Trino 484 的宽度估算与单份输入上限。
- **在写入或 ANALYZE 时采集平均长度，成本否决。** 读到的宽度可以更准，但需要新的采集与发布流程，其他引擎写入的表仍会缺失。
- **把源表大小作为第二条资格路径，设计否决。** Trino 484 允许输出或源表合计任一达标，混合条件中还会给未知项一次 0.9 的折扣。这里要让上限约束实际构建输入。若投影把 30 MiB 的源表放大到有据的 120 MiB，再按源表放行就会绕过默认上限。忽略无据项的折扣，也避免了因自动附加一个未知选择率的非空条件而越过门槛。

## 裁决

1. **依据与估算同轮推导。** 估算行数用于计价。有据行数只采用在当前行集和比较方式上仍有效的依据。合取条件保留有据部分，缺少可用键 NDV 的普通内等值连接不能靠启发式行数取得自动广播资格。表达式有列宽不代表有值分布。缺基础行数时优先用可构建且有据大小在上限内的一侧，否则保留交换前方向。仅缺 NDV 时继续比较代价。
2. **宽度跟随输出位置。** 重复输出重复计，未输出的列不计。定宽列按类型字节数加 1。变长列按非空比例乘非空平均内容字节数再加 5，含偏移和空值标记。与 `SHOW STATS` 共用文件字节转换，VARCHAR、VARBINARY 的展开系数分别为 2.7、1.4。缺失时仅优化器使用 50 字节的内容估算。过滤可改变非空比例，保留原非空平均值。
3. **先按整个连接选合法分布。** 同组内按去掉私有键投影的无序输入组对归并方向。FE 的 `join-distribution-type` 和 `join-max-broadcast-table-size` 对应会话属性 `join_distribution_type` 和 `join_max_broadcast_table_size`，默认分别为 `AUTOMATIC` 和 `100MB`，与 Trino 484 一致。自动广播要求单份有据大小存在且不超过上限。强制广播跳过大小限制，强制分区可复用已有分区。两者都受实现能力限制。全外连接不能广播，空值感知左反连接必须广播，Left Mark 没有分区实现，指定分区时仍在单点与自动广播间选择。
4. **只在实际传输处计网络费。** 计价节点数 N 默认取准入时的 Backend 数。隐藏会话属性 `cost_estimation_worker_count` 仅覆盖计价值，调度仍用真实节点。广播 Exchange 计 N 份构建输入，每条重分区 Exchange 计一份对应输入，已有分区不重复计价。Join 网络费为零。广播 Join 计 N 份建表 CPU 与内存，探测、输出和残余谓词只计一次。执行期内存治理保持独立。

## 接受的妥协（诚实记录）

有据大小仍是估算。倾斜、相关性和高压缩比都可能造成低估，自动广播不能保证内存足够。统计不全也可能让小中间结果错过广播。出现误选时可按语句指定 `PARTITIONED`。集群总工作量反映复制开销，无法预测最慢节点的耗时。

## 何时重新评估

- 连接器能直接提供可用的解码宽度，或实测表明高压缩列反复触发内存拒绝时，重评写入或 ANALYZE 采集平均长度的成本、内容宽度来源和展开系数。
- 派生列或多个相关条件频繁导致广播误选，且有可复现的计划与执行证据时，衡量传播更多统计来源的收益和规划成本。
- 若调度支持分组复制或按节点共享构建结果，按实际接收和构建份数分别重评 Exchange 与 Join 的代价。
