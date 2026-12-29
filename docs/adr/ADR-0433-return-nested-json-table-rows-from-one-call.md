---
id: ADR-0433
title: "Return nested JSON_TABLE rows from one call"
domain: [sql-language]
status: active
supersedes: []
superseded-by: null
partially-superseded-by: [ADR-0435]
partially-supersedes: [ADR-0432]
date: 2026-12-28
provenance:
  - "discussion: 2026-12-28 TRC-12-09 nested JSON_TABLE paths"
code-anchors:
  - "novarocks/scalar/function-types/src/json_path.rs (JsonPathCallParts::children)"
  - "novarocks/scalar/functions/src/json_path/items.rs (evaluate_items, path_items_type)"
  - "novarocks/sql/planner/src/analyzer/json_table.rs (analyze_path_columns)"
  - "novarocks/sql/planner/src/analysis/mod.rs (ComputedUnnest)"
  - "novarocks/sql/planner/src/planner/logical/build/relation.rs (plan_unnest)"
---

## 问题

`NESTED PATH` 让一项再展开成多行，还可以有多个兄弟路径和更深的层。各层的路径求值、父项保留和兄弟拼接由谁完成，父列怎样避免随子行重复计算？

## 背景与执行事实

省略 `PLAN` 时，父子之间按 OUTER 组合，兄弟之间按 UNION 组合。一个父项的两条子路径各选出 m 和 n 项时，产出 max(1, m+n) 行。未参与某行的兄弟，其列和行号都为 NULL。

例如 `[{"id":7,"a":[1,2],"b":[3]},{}]`，对 a 和 b 各写一条子路径，得到四行。id 为 7 的有三行，空对象保留一行。

`UNNEST` 宿主已经负责分页、恢复和左连接补行，见 ADR-0431。Trino 484 用专用算子逐项推进各路径，结果以它为准。

## 考虑过的选项

- **专用算子逐项推进路径，成本否决。** 与 Trino 相同，也不必保留整棵树的项。代价仍是重复分页、序号、补行和行错误处理，见 ADR-0432。
- **每条子路径各做一次左连接，设计否决。** 依次连接会把两个兄弟的明细两两配对，行数由相加变成相乘。
- **标量直接返回组合完的宽行，设计否决。** 父项随每个子行重复保存，头信息带长明细时，占用按子行数放大。
- **先展开全部层再统一计算各列，设计否决。** 父项同样要随子行复制，父列也会重复计算。
- **标量返回嵌套行，逐层展开并计算，采用。** 父列只算一次，之后作为普通列向下传递。

## 裁决

1. **一次调用求出整棵路径树。** 每个父项按声明顺序依次求各条子路径。子路径的上下文是父项，看不到 `PASSING` 的变量，表级错误选项对所有路径相同。
2. **结果类型由路径树决定。** 一条路径贡献项和行号两个字段，有子路径时再加一个数组。兄弟共用这个数组，每个元素依次排列全部兄弟的字段，只填写产生它的那一支。没有子路径时也使用同一形状。
3. **某条路径按 EMPTY 处理错误时，只清空这一条路径。** 已选出的兄弟和父项保留。
4. **每层展开一次，之后立即计算本层的列。** 根层按 ADR-0432 选择连接方式，其余各层都用左展开，数组为空时保留父项一次。投影只留下算出的列和尚未展开的数组，不再携带父项。
5. **列按声明位置输出，全部路径名和列名不得重复。** 父层的列可以写在两个 `NESTED` 之间。
6. **`PLAN` 仍在分析时拒绝**，返回 `NOT_SUPPORTED`。

ADR-0432 的错误选项、列计算、连接条件和裁剪规则继续有效。它的 `ARRAY(JSON)` 结果由第 2 条替代，对 `NESTED PATH` 的拒绝由本文取消。

## 接受的妥协（诚实记录）

一份文档的整棵路径树在输出首行前求完并同时保留。父项和子项都有编码，占用约为文档大小乘以层数，计入原 Task。带较小 LIMIT 的查询也会求完整棵树。

路径在全部列之前求值。同一文档中既有后面的路径错误，又有前面列的转换错误时，本引擎先报路径错误，Trino 484 可能先报列错误。两者都使查询失败。

## 何时重新评估

- 若单份文档的路径树占用成为内存瓶颈，比较按父项分批求值与一次求完的开销。
- 支持 `PLAN` 时，若某种组合无法由嵌套行加左展开表达，重新考虑组合的位置。
