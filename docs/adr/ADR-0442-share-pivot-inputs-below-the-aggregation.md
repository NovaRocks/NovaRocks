---
id: ADR-0442
title: "Share PIVOT inputs below the aggregation"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes: [ADR-0441]
date: 2026-12-29
provenance:
  - "discussion: 2026-12-28 TRC-12-19 PIVOT tuples, aggregates and grouping sets"
code-anchors:
  - "novarocks/sql/planner/src/analyzer/pivot.rs (compute_inputs_once, keep_matching_rows, bind_pivot_value)"
---

## 问题

PIVOT 可以按多列的元组取值，写多个聚合算式，每个调用带自己的 FILTER 和子查询，还能用 ROLLUP、CUBE 或 GROUPING SETS 分组。这些部分按取值复制时，哪些要各有一份，哪些只能算一次？

## 背景与执行事实

[ADR-0441](ADR-0441-expand-pivot-into-filtered-aggregates.md) 把 PIVOT 在分析时展开成带 FILTER 的聚合。一条 PIVOT 有 m 个取值和 n 个聚合算式，就有 m × n 个输出列。

| 部分 | 份数 |
|---|---|
| 聚合算式及其中的调用 | 每个取值一份 |
| 调用的参数、FILTER 和排序键 | 每个输入行一个值，各份共用 |
| 分组键 | 每个书写位置一列，与取值无关 |

普通 SELECT 列表支持 EXISTS 和 IN 子查询，聚合调用的 FILTER 位置不支持。Trino 484 接受聚合参数和 FILTER 里的子查询，拒绝聚合之外的子查询。

## 考虑过的选项

- **子查询随调用按取值复制，否决。** 同一个子查询要执行 m 次，含易变函数时各列还会读到不同的值。
- **只为易变输入加投影，子查询留在 FILTER 中，否决。** 聚合要另外支持 EXISTS 和 IN，与 SELECT 列表重复。
- **先展开分组集合，再求聚合输入，否决。** 展开后分组列可能已被置为 NULL，小计会漏掉本应匹配的行。
- **子查询和易变输入先在聚合之下的投影里求值，再展开分组集合，采用。**

## 裁决

1. **聚合算式整体复制。** 算式里的每个调用都得到新的 `AggregateOccurrence`，调用之间的运算随之复制。
2. **取值的比较在前，书写的 FILTER 在后。** 两者相与。元组取值要求每列都相等，任何一列比较得 NULL 时该行不算匹配。
3. **子查询和易变输入每行只算一次。** 聚合的参数、FILTER 或排序键含有它们时，先成为聚合之下投影的一列，各份调用读这一列。子查询在这里是普通的 SELECT 项。
4. **聚合之外的子查询返回 `NOT_SUPPORTED`。** 它要按取值复制，Trino 同样拒绝。
5. **分组集合沿用 GROUP BY 的展开。** 聚合输入和取值比较用原始行的列值，小计也按原来的列值选行。

## 接受的妥协（诚实记录）

- 聚合之下投影里的子查询沿用 SELECT 列表的能力，相关 EXISTS 仍返回 `NOT_SUPPORTED`，Trino 接受。
- 含子查询或易变输入时多一层投影，没有它们时不加。

## 何时重新评估

- SELECT 列表支持相关 EXISTS 时，核对这里的拒绝是否随之消失。
