---
id: ADR-0445
title: "Rewrite LATERAL queries into joins while building the logical plan"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes: []
date: 2026-12-28
provenance:
  - "discussion: 2026-12-28 TRC-12-20 correlated LATERAL"
code-anchors:
  - "novarocks/sql/planner/src/planner/logical/build/lateral.rs (LateralPlanner)"
  - "novarocks/sql/planner/src/analyzer/resolve_from.rs (check_lateral_join)"
  - "novarocks/sql/planner/src/analysis/cte.rs (CteDefinitionKind::Correlated)"
---

## 问题

`o LEFT JOIN LATERAL (SELECT r.label FROM r WHERE r.k = o.k) u ON TRUE` 的右边要读当前的左行。执行端没有逐行重跑子查询的算子，这种引用在哪里消去，怎样保住重复的左行和没有匹配的左行？

## 背景与执行事实

标量子查询用 `Apply` 表示，由优化器规则改写。它断言每个左行至多得到一行，不能承载多行结果。普通连接按行工作，两个相同的左行会各自匹配，重复次数不会丢失。优化器会把连接上方的等值过滤并入连接条件。

## 考虑过的选项

- **扩展 Apply，由优化器规则逐条去相关，否决。** 多行 Apply 在改写完成前没有可执行的形式，每条遍历 Apply 的规则都要多认识一种语义。
- **一律给左行编号，算完右边再按编号连接回来，本项不采用。** 投影、过滤和连接本来就按行工作，编号只增加列和一次连接。聚合与取前几行会跨行混合，那时才需要编号。
- **构建逻辑计划时改写成普通连接，采用。** 优化器和执行端只看到已有节点。

## 裁决

1. **引用按作用域解析。** 先找本层，再找外层。只有 LATERAL、UNNEST 和 JSON_TABLE 能看到同一个 FROM 中排在前面的关系，普通派生表只能看到更外层已经放行的关系。RIGHT 和 FULL 连接的右边不能读左边。
2. **内连接把左输入推进右计划。** 左输入落在所有读取它的节点之下，右边的投影、过滤和内层连接原样保留在上方。
3. **左连接只连接不读左列的部分。** 右计划拆成基础关系、过滤和输出三份。基础关系用全部过滤和 ON 作为连接条件，读左列的输出在连接之后计算。
4. **命中由单独的标记表示。** 基础关系带一列 TRUE，连接补 NULL 后就能区分真实的全 NULL 行与补出来的行。计算列在没有命中时直接得到 NULL，不求值。
5. **求值范围不变宽。** 可能报错的过滤只在前面的过滤都成立时求值。易变的输出只有一个读取者，做不到时返回 NOT_SUPPORTED。
6. **读左列的 WITH 查询在引用处展开。** 它不能成为共享的 CTE 生产者。为了不重复求值，只允许引用一次。
7. **改写不了的形状在规划时拒绝。** 错误是 NOT_SUPPORTED，位置指向 LATERAL 查询。

## 接受的妥协（诚实记录）

- 读左列的聚合、DISTINCT、窗口、LIMIT 和集合运算尚不支持。左连接的右边含读左列的标量子查询或外连接时同样拒绝。
- 表达式子查询里的 LATERAL 和派生表，不能读取该子查询的外层列。Trino 接受其中一部分。
- 接受的范围与 Trino 484 不完全重合。Trino 拒绝的部分投影、EXISTS 和隔层引用，这里可以执行。
- 引用读左列的 WITH 查询两次会被拒绝，Trino 在它没有过滤时接受。

## 何时重新评估

- 引入左行编号之后，左连接的这些限制可以改用编号连接回来的统一形式。
