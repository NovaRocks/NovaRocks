---
id: ADR-0488
title: "Group shared DISTINCT inputs before ordinary aggregation"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: 2027-01-01 shared DISTINCT input projection and aggregate binding"
  - "reference: Trino 484, e2d50bb733e193607c44be84ad80ce2430ba1d01, SingleDistinctAggregationToGroupBy"
symptoms:
  - "按 region 统计不同的 lower(name)，为什么计划有两层聚合？"
  - "去掉 DISTINCT 后为什么不能沿用原来的函数状态？"
code-anchors:
  - "novarocks/sql/planner/src/optimizer/rewrite/rules/single_distinct_aggregation_to_group_by.rs (SingleDistinctAggregationToGroupBy)"
  - "novarocks/sql/planner/src/optimizer/rewrite/rules/single_distinct_aggregation_to_group_by/inputs.rs (Inputs::bind)"
  - "novarocks/sql/planner/src/optimizer/rewrite/rules/single_distinct_aggregation_to_group_by/binding.rs (ordinary_call)"
  - "novarocks/sql/planner/src/optimizer/statistics_demand.rs (may_stage_after_grouping)"
---

## 问题

按地区计算不同的小写名称数时，两台 Worker 都可能读到同一个名称。怎样让它在同一个地区只计一次，又让同一地区的不同名称都进入最后的计数？

## 背景与执行事实

原分组键决定结果行。DISTINCT 的实参决定组内哪些输入等价。先按地区和小写名称分组，每对值只留下一个代表，再按地区做普通 COUNT，就能让每个名称恰好参加一次更新。NULL 也能形成一组，是否计入由普通函数决定。ROW 整体是一个值，字段含 NULL 与整行是 NULL 有不同含义。

调用的位置也有语义。两个回归函数可以按不同顺序消费相同的两列，去重用同一组键，但每个函数仍要按自己的次序读列。原绑定还可能选择了 DISTINCT 专用实现或包装状态，清掉标志无法改变它所消费的数据。

## 考虑过的选项

- 保留每个调用自己的集合。它适用于各调用选行或判等条件不同的情况，见 [ADR-0479](ADR-0479-wrap-grouped-aggregates-for-distinct-input.md)。多个函数处理相同的键时会重复去重。
- 扩展物理拆分。在物理搜索时才引入表达式计算和两层分组，逻辑阶段的列裁剪、视图匹配与普通聚合选择就看不到新输入。
- 采用 Trino 484 的单组 DISTINCT 改写。在逻辑阶段明确共享值，沿用已有的分布要求和执行机制。

## 裁决

裁剪无用调用后，若剩余调用全部按同一组实参去重，逻辑规则在原输入上投影所需表达式。已有列可直接引用。按绑定身份和同一行求值资格复用值，保留会报错的必要计算所在的行域，各次独立的易变调用保留各自的位置。

下层按原分组键与实参的并集分组。上层恢复原分组键、输出列和布局，为每个调用按原次序和重数绑定普通更新，检查精确结果类型，保留十进制溢出策略。全局空输入仍由上层生成结果。两层分别满足既有的分布和本地分组要求，见 [ADR-0467](ADR-0467-complete-aggregate-groups-on-every-driver-of-a-task.md)。只有改写后上层可能选择分阶段执行时，才为此选择预取统计，见 [ADR-0425](ADR-0425-request-planning-statistics-by-bound-input.md)。

逐调用过滤、内部排序、已投影的独立通道、Repeat 和空分组集保留原路径，见 [ADR-0253](ADR-0253-aggregate-filters-select-original-rows-per-call.md)。原分组键或实参含 JSON 时，细分分组会改变代表行及其类型深度，也保留原路径。混合调用继续使用原有物理规则。

## 接受的妥协（诚实记录）

键很少重复时，多一层分组可能增加网络和计算开销。规则按语义资格执行，不按估计重复率开关。裁剪前可能为后来消失的选择取统计。无序输入的到达次序可能变化，数值结果和溢出沿用 [ADR-0454](ADR-0454-keep-numeric-aggregate-order-and-result-types.md) 的约定。

## 何时重新评估

如果高基数负载测得持续退化，重新比较两种计划的成本。如果 JSON 代表值的选择可以独立于完整分组元组，或引入多组 DISTINCT 的选行机制，重新评估适用范围。
