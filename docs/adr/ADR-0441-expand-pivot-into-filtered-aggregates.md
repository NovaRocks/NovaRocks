---
id: ADR-0441
title: "Expand PIVOT into filtered aggregates during analysis"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-superseded-by: [ADR-0442]
partially-supersedes: []
date: 2026-12-28
provenance:
  - "discussion: 2026-12-28 TRC-12-18 PIVOT"
code-anchors:
  - "novarocks/sql/planner/src/analyzer/pivot.rs (analyze_pivot)"
  - "novarocks/sql/planner/src/analyzer/pivot/label.rs (label)"
---

## 问题

`t PIVOT (sum(n) FOR item IN ('x', 'y') GROUP BY region)` 把每个取值变成一列。这项展开放在哪一层，各列怎样保证只读到自己的行？

## 背景与执行事实

列数、列名和类型在分析时就要确定，取值因此只能是查询内固定的表达式。聚合已经支持逐调用的 FILTER，没有命中的分组仍会保留，`count` 得零，`sum` 得 NULL。规划器按 `AggregateOccurrence` 认定同一次调用，出现位置相同的调用只算一次。

## 考虑过的选项

- **新增 PIVOT 逻辑节点，由规划器展开，否决。** 名称、类型和访问检查都在分析时完成，规划器只会再做一遍普通聚合的工作。每个遍历关系的规则也要多认识一种节点。
- **用 CASE 把不匹配的参数改成 NULL，否决。** `count(*)` 没有参数，`array_agg` 会保留这些 NULL。
- **每个取值各扫一次再连接，否决。** 扫描次数随取值增长，还要另外补回没有命中的分组。
- **分析时写成一次带 FILTER 的聚合，采用。** 后续阶段只看到普通子查询。

## 裁决

1. **PIVOT 在分析后就是一个派生关系。** 它等于一条没有 WHERE 的分组查询，外层只能看到分组键和各取值列。
2. **调用只绑定一次，再按取值复制。** 每份复制得到新的 `AggregateOccurrence`，FILTER 是 `FOR 列 = 取值`。两个相同的取值也各有一列。
3. **每个取值单独与列比较。** 两边先取共同类型，取值不会先转成列的类型。NULL 与任何值比较都是 NULL，所以 `NULL` 取值的列总是空的。
4. **易变的聚合输入只算一次。** 参数含 `random()` 这类调用时，先在聚合之下的投影里求值，各列读同一个结果。
5. **列名来自书写形式。** 没有别名时使用 Trino 格式化后的取值文本。它与仓库的 SQL printer 在大小写和括号上不同，由 `label` 单独负责，不改变 printer。
6. **检查按固定顺序进行。** 依次是取值个数与别名、输入、FOR 列、各取值、分组键、聚合，首个错误指向原文位置。

## 接受的妥协（诚实记录）

- 聚合状态和过滤次数随取值个数增长。取值很多时，与手写同样多的 `FILTER` 调用代价相同。
- EXPLAIN 显示展开后的聚合，不出现 PIVOT 字样。
- 列名格式跟随 Trino 484。Trino 改变格式化规则时，需要再次对照。

## 何时重新评估

- 有实际查询用到上百个取值，并测出逐列过滤是主要开销时。
