---
id: ADR-0424
title: "Share cost evidence within one refresh comparison"
domain: [frontend-mv]
status: active
supersedes: []
superseded-by: null
date: 2026-12-27
provenance:
  - "discussion: 2026-12-27 reusing historical source preparation and table statistics across refresh alternatives"
  - "reference: Trino 484, commit e2d50bb733e193607c44be84ad80ce2430ba1d01"
symptoms:
  - "同一轮刷新比较多个方案时，为什么同一个快照会被反复估算？"
  - "MvRefreshPreparationIo::compare_refresh_costs"
code-anchors:
  - "novarocks/server/coordinator/src/query_execution/mv_assembly/refresh_preparation/io_gate/cost_evidence.rs (MvRefreshPreparationIo::compare_refresh_costs, historical_cost_source, Evidence)"
  - "novarocks/server/coordinator/src/query_execution/mv_assembly/refresh_preparation/io_gate.rs (content_statistics)"
  - "novarocks/server/coordinator/src/query_execution/mv_assembly/refresh_preparation/pure_reader.rs (choose_content_strategy)"
  - "novarocks/server/coordinator/src/query_execution/mv_assembly/refresh_cost.rs (cost_candidate, register_volume)"
  - "novarocks/server/coordinator/src/query_execution/mv_assembly/content_estimate/join.rs (right_from_metadata)"
---

## 问题

一次物化视图刷新会比较多种维护方案。哪些源元数据和统计可以共享，怎样保证每个候选仍按自己的扫描范围和权限计算成本？

## 背景与执行事实

需要刷新时，先按 [ADR-0420](ADR-0420-apply-row-filters-and-column-masks-at-relation-boundaries.md) 判断读取策略对可选方案的影响。带策略的内容刷新仅在满足追加条件、只有一个差异窗口且确定没有负权重时允许追加，否则需要完整替换。受策略影响的私有聚合需要全量重算。这些路径不进入候选成本比较。

一个候选可能只关心目标文件字节，另一个需要基表行数和字节，连接还可能需要某些字段的不同值数量（NDV）。各候选建立自己的 SQL 绑定。同一张表的两次引用可以有不同绑定，同一个编号在两个候选中也可能指向不同的表。

| 成本输入 | 依据 |
|---|---|
| 完整源 To 或目标快照 | 原观察下的表元数据、统计数据版本和所需指标。 |
| 历史 From | 按原观察、对象与历史修订取得的快照元数据。能否读取该投影由使用方先判断。 |
| Delta | [ADR-0423](ADR-0423-compare-iceberg-endpoints-once-and-recheck-frozen-descriptors.md) 的相消前事件行数上界与差异文件字节。 |
| 精确分区切片 | 该切片自身的读取范围和体量。 |

## 考虑过的选项

- **在一次成本比较内复用兼容结果（采纳）。** Trino 484 的 [CachingTableStatsProvider](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/core/trino-main/src/main/java/io/trino/cost/CachingTableStatsProvider.java) 按句柄复用表统计。这里各候选独立绑定，且可以只请求部分指标，因此还要识别共同的原观察和统计结果覆盖的指标。
- **每个候选独立访问连接器（成本否决）。** 最容易保持各自的适用条件，却可能在同一期限内反复准备同一个历史快照、重复读取相同的清单。保留候选独立登记即可检查绑定冲突。
- **按表名、快照号或 SQL 绑定编号共享（设计否决）。** 这些键无法单独区分权限、目录代次、表替换、读解释和统计版本。
- **跨刷新保留结果（待评估）。** 可能缩短重复 EXPLAIN 和刷新的准备时间，需要独立的授权复核、失效与资源回收方案。

## 裁决

1. **比较结束即释放。** 内容维护与私有聚合各自在原准备 I/O 作用域内登记一次比较，串行候选共享该次结果。读取前检查原操作是否仍有效，不跨 I/O 持锁。正常返回、错误和取消均由比较作用域清退。EXPLAIN、实际刷新、重试及写入计划统计独立取证。
2. **历史准备与统计结果分开。** 在相同规划绑定和操作身份下，历史准备还须匹配原观察、表对象、快照选择、解释方式及修订，排除精确切片。只保存成功且匹配的历史回执。每个调用者仍检查自己的读取资格和版本，历史回执不能写进只接收原 To 的来源清单。
3. **一次结果覆盖整次请求。** 在发起统计读取之前核对原观察、表身份与版本、schema、统计数据版本及所需指标。同一份结果必须覆盖本次全部指标，保留逐项来源、依据、数值性质与修订。相同端点的行数、字节和所需连接键 NDV 可一起取。已取得的完整体量可供只读字节的调用者使用。仅有字节时不能推导行数或 NDV。新指标出现时重新取足，不把尚未请求的指标解释成缺失。
4. **保留原始失败语义。** 读取失败或结果含有错误指标时不复用，也不拼接多次结果。已有修订被新修订取代时淘汰旧证据。缺失指标按各调用者的原规则处理。估算完整扫描体量时，清单行数允许精确值或上界，文件字节必须有同一数据版本的精确依据。
5. **各方案独立登记和竞争。** 用候选自己的绑定及版本登记体量，允许同一冻结 To 的 Current 别名，冲突就报错。完整替换仍参与比较。成本结果不能授予窗口资格、补足未消费的差异或替代发布核验。聚合刷新仍先确认状态表，再发布结果表。

## 接受的妥协（诚实记录）

复用范围刻意限定在一个比较内。两次看似相同的请求只要原观察不一致就会重新访问。新增指标也可能让连接器再次读取已覆盖的字段。比较期间需要暂时保留历史回执和统计结果，换取候选之间少做重复准备，不承诺整次刷新只访问一次存储。

## 何时重新评估

- 若候选数量、访问成本或保留量的实测结果表明复用开销超过重复读取，重新比较按候选独立取证和共享结果的代价。
- 若改成并行比较，先明确并发请求合并、取消归属和共同期限。当前串行比较只复用已经完成的结果。
- 只有在多次刷新重复读取同一观察的开销显著，且已有可复核的权限、目录代次与统计修订失效机制时，才评估跨尝试复用。
