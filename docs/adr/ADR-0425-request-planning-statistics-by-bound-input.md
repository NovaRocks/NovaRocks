---
id: ADR-0425
title: "Request planning statistics by bound input"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
date: 2026-12-27
provenance:
  - "discussion: 2026-12-27 statistical demand after SQL binding and before synchronous optimization"
  - "reference: Trino 484, commit e2d50bb733e193607c44be84ad80ce2430ba1d01"
symptoms:
  - "只投影一列，为什么规划时要读整张表的清单？"
  - "StatsMissingReason::NotRequested"
code-anchors:
  - "novarocks/sql/planner/src/compiler/completion_driver/statistics_demand.rs (collect)"
  - "novarocks/sql/planner/src/optimizer/statistics_demand.rs (Choices::inputs)"
  - "novarocks/sql/planner/src/compiler/completion_driver.rs (statistics_or_optimize_step)"
  - "novarocks/sql/planner/src/optimizer/statistics.rs (Statistics::apply_row_bound)"
---

## 问题

优化器在内存中同步选计划，连接器要异步读表统计。编译器怎样在优化前确定哪些输入值得读，没读的输入又能展示哪些估算？

## 背景与执行事实

表名解析、权限检查和物化视图候选准备完成后，SQL 已有绑定过的逻辑树、会话设置和参与规划的 Worker 数。此时还没有最终物理计划。Iceberg 计算一份完整表统计可能要读完数据清单。即使扫描按需取批，提前取统计也会让第一行等到最后一份清单。

| 选择 | 需要追溯的输入 |
|---|---|
| 连接顺序、分布、运行时过滤放置 | 可能影响比较的连接输入，包括 Apply 消除相关性后可能产生的连接。 |
| 聚合下推、分阶段聚合、DISTINCT、TopN | 仍有实现或改写可选的子树。只剩一种去重实现时，计算它的成本本身不产生需求。 |
| 共享 CTE | 沿使用处回到生产者。多个引用可能需要选择如何解除等待环。 |
| 物化视图改写 | 仍有资格竞争的基表和替代目标。只按来源名称找到的聚合视图不能替代明细投影。 |

## 考虑过的选项

- **在补全阶段合并需求（采纳）。** Trino 484 的 [CachingTableStatsProvider](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/core/trino-main/src/main/java/io/trino/cost/CachingTableStatsProvider.java) 按表句柄复用统计，[LogicalPlanner](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/core/trino-main/src/main/java/io/trino/sql/planner/LogicalPlanner.java) 区分显式收集与只用已取结果。NovaRocks 在现有异步补全边界按绑定聚合需求，保留同步优化器。
- **按 SQL 表面形状豁免（设计否决）。** 识别单表和 LIMIT 很便宜，但单表仍可能有视图竞争，有序 LIMIT 也可能有多种 TopN 方案。同一个绑定还可能被另一条分支使用。
- **所有绑定都取统计（成本否决）。** 规则变化时最省维护，却会让没有比较机会的投影承担全表元数据读取，甚至因未用的统计失败。
- **优化器遇到缺项就挂起取数（成本否决）。** 可以更接近实际使用量。代价是搜索、改写及物理规划都要能挂起恢复，或拿到结果后重新优化。

## 裁决

1. **选择者说明条件。** 优化规则和物理放置逻辑提供开关与必要条件。确定不适用的规则不提需求，尚取决于后续改写、表达式或成本的选择保守保留。新增依赖估算的选择时，同步维护它对输入的需求。
2. **整表统计按绑定取并集。** 从可达的结果分支沿输入和 CTE 引用传播需求。相同 `SqlTableBindingId` 汇总所有理由，按原指标口径一次请求。不同绑定即使同名也不合并。保留 `TableChanges` 的排除规则。需求为空时直接进入优化，绑定与授权照常完成。
   - 当估计依赖分区选择时，只在这一步标记需要统计的扫描。逻辑改写后，按每次扫描的关系请求异步取得统计。原绑定固定目标与类型，关系请求标明这一次选择，返回时分配独立的 `StatsRef`。CTE 展开即使复制了原扫描，也不会覆盖另一次选择的估计。
   - Hive 在完整选择内按原名取样。同一请求内，观察、所选分区、所需列及会话设置相同才复用估计。原始列统计仍按 [ADR-0498](ADR-0498-cache-hive-observations-per-request-and-installation.md) 复用。列出的分区尚未过完原条件时不取样。不同于原始计数，估算行数允许小数，NULL 比例、普通不同值数、大小与范围分别保留，原始精确计数与 Theta 证据仍按原类型传递。
   - 成本搜索从选中分区的行数出发，只再估计其余条件。执行阶段是否移除条件仍由原下推协商决定。例如同表两个日期分别有 10 和一亿行，左侧另有金额条件时，左侧从 10 行估计金额过滤，右侧仍从一亿行开始。
3. **语句用途优先。** 普通扫描、投影、过滤和无序 LIMIT 在没有其他理由时不取统计。显式估算、EXPLAIN ANALYZE、SHOW、ANALYZE、写入及刷新按各自原有要求取证。普通查询详情和运行计数不会额外触发表统计。
4. **缺失保留原因。** 未请求的绑定保留身份和统计引用，标明 `NotRequested`。请求后不可用沿原缺失规则处理。已取得的指标保留各自依据。引用没有对应绑定、证据损坏、取消与超时仍沿原错误路径处理。
5. **逐项证明估算。** 内部成本占位不能收紧可展示的上界。未知输入加 `LIMIT 200000`，单凭 LIMIT 可知的上界是 200000。行宽、字节和不同值数量各用自己的依据，自动广播仍按 [ADR-0377](ADR-0377-qualify-broadcast-by-grounded-build-size.md) 判断。

## 接受的妥协（诚实记录）

预判可能多取最终未使用的统计。规则适用条件和需求判断必须一起演进。省下的只是规划时的统计读取。实际扫描仍需读取自己依赖的清单，可能在已有数据页之后才发现错误。普通查询的估算详情也可能比显式 EXPLAIN 少。

## 何时重新评估

- 当完整统计能随原目录观察低成本取得，且不会引入额外失败依赖时，复核统一取数与维护需求判断的成本。
- 当规划器支持可恢复搜索，或观测到保守预判长期读取大量未使用的统计时，比较按实际需求挂起取数的代价。
- 当新规则能通过当前输入图之外的路径改变分布、改写或放置时，先扩展需求传播，再启用该选择。
