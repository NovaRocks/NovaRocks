---
id: ADR-0435
title: "Combine JSON_TABLE paths inside the call"
domain: [sql-language]
status: active
supersedes: []
superseded-by: null
partially-supersedes: [ADR-0433]
date: 2026-12-28
provenance:
  - "discussion: 2026-12-28 TRC-12-10 JSON_TABLE plans"
code-anchors:
  - "novarocks/scalar/function-types/src/json_path.rs (JsonPathNesting, JsonPathRows)"
  - "novarocks/scalar/functions/src/json_path/items.rs (nested_arrays)"
  - "novarocks/sql/planner/src/analyzer/json_table/plan.rs (DeclaredPaths::bind)"
  - "novarocks/sql/planner/src/analyzer/json_table.rs (expand_rows)"
---

## 问题

`PLAN` 可以指定父子之间用 INNER 或 OUTER，兄弟之间用 UNION 或 CROSS，还能按路径名任意嵌套。这些组合由标量完成，还是由展开计划完成？

## 背景与执行事实

一项的两条子路径各选出 2 行和 3 行，UNION 得 5 行，CROSS 得 6 行。两条都没有行时，OUTER 保留父项一行，INNER 去掉它。

父项去留取决于更深各层是否产行。例如 `r OUTER ((a INNER b) CROSS c)`，只要 a 的每一项都没有 b，整个乘积就是空的，r 仍要补一行。

路径求值次序会影响结果。Trino 484 中，`(a UNION b) CROSS c` 先求 a 和 b，b 出错则查询失败。`c CROSS (a UNION b)` 先发现 c 没有行，就不再求 b，返回零行。

## 考虑过的选项

- **用 INNER 和 LEFT 展开表达父子关系，设计否决。** 父项在外层展开时还不知道更深层是否产行。逐层过滤后，外层的 OUTER 已经无法补回被去掉的父项。
- **标量直接输出乘积，成本否决。** 占用从各因子行数之和变为乘积，带较小 LIMIT 的查询也要先生成全部组合。
- **标量决定空与非空，展开宿主生成乘积，采用。**

## 裁决

1. **三种写法归一为一棵组合树。** 省略 `PLAN` 等于每层 OUTER 加 UNION。树随调用请求传递，叶子依次对应子路径。同类的嵌套分组合并为一层。
2. **UNION 共用一个数组，CROSS 每个因子各占一个数组。** 结果类型由组合树推出，编码端与解码端用同一推导。
3. **标量决定父项去留。** 组合没有行时，OUTER 保留父项并留空下层数组，INNER 去掉父项。其余父项保留原来的行号。
4. **CROSS 按计划次序求值，遇到没有行的因子就停止。** UNION 求出全部分支。
5. **展开计划只有左展开。** 数组按计划次序深度优先展开，乘积因此以左侧因子为外层，并按页推进。
6. **列的位置只由 `COLUMNS` 决定。** 组合树中的次序不影响列。
7. **名称在分析时核对。** `PLAN DEFAULT` 要求全部嵌套路径有名，具名计划还要求根有名，每条路径在自己的层级恰好出现一次。错误分别为 `MISSING_PATH_NAME` 和 `INVALID_PLAN`，在列和重名错误之后报告。

ADR-0433 第 2 条的共用数组改为仅用于 UNION，第 6 条对 `PLAN` 的拒绝取消，其余继续有效。

## 接受的妥协（诚实记录）

一个因子会求完全部行，才去求下一个因子。若它在首行之后才遇到路径错误，而后面的因子为空，Trino 484 返回零行，本引擎在 `ERROR ON ERROR` 下报错。要一致就须让每条路径可以中途暂停再继续。这种查询本身带有坏数据，提前报错不会给出错误结果。

## 何时重新评估

- 若实际查询依赖上述惰性，或单个因子的占用成为瓶颈，考虑可暂停的路径求值。
