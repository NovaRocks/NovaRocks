---
id: ADR-0478
title: "Plan only the subqueries whose results are read"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0327
    scope: "Rule R5 for the row-count assertion of a scalar subquery whose result nobody reads. The assertion of a subquery that is read, every other internal assertion and all other rules remain in force."
    link: "ADR-0327-separate-predicate-movement-from-scan-constraints.md"
date: 2026-12-31
provenance:
  - "discussion: 2026-12-31 unread subqueries, aligned with Trino 484"
related: [ADR-0327, ADR-0420, ADR-0470, ADR-0473]
code-anchors:
  - "novarocks/sql/planner/src/planner/logical/build/read_columns.rs (read_columns)"
  - "novarocks/sql/planner/src/planner/logical/build/query.rs (plan_query)"
  - "novarocks/sql/planner/src/planner/logical/build/subquery/placement.rs (project_unread)"
---

## 问题

派生表、视图或 `WITH` 里算了一个子查询，外层却没有用到这一列。这个子查询还要不要执行，标量子查询的行数还要不要检查？

## 背景与执行事实

- 标量子查询返回多行时要报错。计划里由一个校验节点或校验列完成，它不能像普通投影那样按“没人读”删除，因为优化器分不清它检查的结果是否还有人要。
- 子查询一旦进入计划，它的扫描、去相关产生的连接和聚合都会执行。列裁剪只能去掉列，去不掉决定行数的连接。
- 带行过滤的 `INSERT` 把检查写成内层查询的一个私有输出列，外层从不读它，见 [ADR-0420](ADR-0420-apply-row-filters-and-column-masks-at-relation-boundaries.md)。按“没人读”省略会放过或误拒写入。
- 登记过的子查询在使用它的那一层放置，见 [ADR-0473](ADR-0473-plan-subqueries-at-their-consuming-relation.md)。放置之前，整条语句的引用关系已经确定。
- Trino 484 在规划后裁剪没有人读的输出，连同行数检查一起去掉，所以这类查询正常返回。去重、`INTERSECT`、`EXCEPT`、分组键和带 `LIMIT` 的排序要用到整行或键值，其中的子查询照常执行。

## 考虑过的选项

- **放宽优化器的列裁剪，允许删除没人读的校验，设计否决。** 计划树上的校验节点不带归属，私有写入检查与标量子查询的行数检查看起来相同，裁剪规则要猜测来源。
- **先照常规划，再从计划树上摘掉没人读的子查询，成本否决。** 去相关后，子查询已经和外层的连接、聚合混在一起，每种形状都要有自己的撤销规则。
- **分析时就不登记没人读的子查询，设计否决。** 分析里层时还不知道外层读什么。提前省略还会丢掉名称、类型和权限检查。
- **逻辑规划开始时遍历一次分析结果，算出被读的列，放置时查询，采用。** 分析结果和优化器规则都不改变。

## 裁决

1. **没有人读的子查询不进入计划。** 它的输入不扫描，行数不检查，结果列保留原列号，填常量。标量子查询和集合比较填 `NULL`，多列标量子查询填各字段为空的 ROW，`EXISTS` 填 `FALSE`。名称、类型和权限仍在分析时检查。
2. **默认算被读。** 可以省略的只有按位置传递的输出，即 `SELECT` 输出项、派生表、视图和 `WITH` 的列、`UNION ALL` 的列，以及子查询的结果列。过滤、连接条件、分组键、`HAVING`、排序键、`UNNEST` 参数、行模式的分区和排序等表达式都是起点。新增一种关系或表达式时，没有归类的一律按被读处理。
3. **内部断言总是起点。** 含内部断言的输出项不论外层是否读取都算被读，它用到的子查询也随之保留。这一条不能由外层的使用情况推翻。
4. **比较或计数整行的地方读全部列。** 包括 `SELECT DISTINCT`、`UNION ALL` 以外的集合运算和递归 `WITH`。`EXISTS` 只看有没有行，不读内层的输出。
5. **排序按它是否执行判断。** 按 [ADR-0470](ADR-0470-skip-query-ordering-that-no-reader-observes.md) 跳过的排序不读它的键，关闭该开关后照常读取。

## 接受的妥协（诚实记录）

- 数据错误可能不再暴露。多行的标量子查询在没人读时不报错，加上对这一列的引用后才报错。Trino 相同。
- 递归 `WITH` 的列全部算被读，比 Trino 保守。Trino 会省略递归查询里没人读的子查询，这里仍会执行并检查行数。省略它需要判断各轮之间的依赖，收益不大。
- 没有被引用的 `WITH` 仍作为生产者进入逻辑计划，只是其中没人读的子查询已经是常量。
- 每条语句多遍历一次分析结果，成本与表达式节点数成正比。

## 何时重新评估

- 递归 `WITH` 中没人读的子查询成为实际的性能或兼容问题时，按轮次分析依赖。
- 校验节点能在计划树上标明它保护的结果时，重新比较由列裁剪统一处理的做法。
- 优化器改写产生大量新的无人读取的子查询，而分析结果上看不出来时，重新比较在计划树上摘除的做法。
- 新增把检查写成输出列的写入路径时，确认它使用现有的内部断言，否则规则 3 认不出来。
