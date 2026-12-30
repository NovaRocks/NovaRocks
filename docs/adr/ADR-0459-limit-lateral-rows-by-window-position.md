---
id: ADR-0459
title: "Limit LATERAL rows by their window position"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes: []
date: 2026-12-28
provenance:
  - "discussion: 2026-12-28 TRC-12-22 correlated ORDER BY and row limits"
related: [ADR-0431, ADR-0438, ADR-0448, ADR-0449]
code-anchors:
  - "novarocks/sql/planner/src/planner/logical/build/lateral/limit.rs (push_limit, decompose_limit, limit_rows, expand)"
  - "novarocks/sql/planner/src/planner/logical/build/lateral.rs (keyed_body)"
---

## 问题

`o LEFT JOIN LATERAL (SELECT v FROM d WHERE d.k = o.k ORDER BY v LIMIT 1) u ON u.v > 6` 要在每个左行自己的明细里取一行。ADR-0448 的改写把明细和左行连在一起，普通的 LIMIT 会对全部左行只取一行。

`t LEFT JOIN LATERAL (SELECT x FROM UNNEST(t.a) e(x) LIMIT 2) u ON TRUE` 还有第二个问题：展开读左列，不能先算好右侧再连接。

## 背景与执行事实

- 优化器会把 `row_number` 或 `rank` 上的上界过滤改成分区取前几行，不需要新增算子。
- 展开算子支持左连接。没有元素的左行得到一行 NULL，这一行的序号也是 NULL（ADR-0431）。
- Trino 484 同样用窗口位置改写，但对关系只接受不带 OFFSET 和 WITH TIES 的等值相关取行。

## 考虑过的选项

- **逐个左行执行右侧，否决。** 左行多时扫描次数随之增长，也没有现成的执行路径。
- **在 LEFT 下取行后按左行编号回连，否决。** 左输入要被读两次，或者先物化。
- **改写成窗口位置上的过滤，采用。**

## 裁决

1. **内连接按左行编号分区。** 复用 ADR-0449 的编号。排序键和相关条件可以读左列。
2. **LEFT 按等值相关条件的右侧分区。** 先取行再连接，等值条件和 ON 成为连接条件。ON 拒绝取出的行后不会递补下一行。
3. **跳过的行按 `row_number` 计，保留的上界按 `row_number` 或 `rank` 计。** WITH TIES 用 `rank`，与最后一行并列的行名次不大于上界。
4. **LIMIT 0 用零行常量替换右侧。** 右侧的表达式不求值，也不读表。
5. **投影留在取行之下。** 未被选中的行也会计算投影，除零照常报错，与 Trino 一致。
6. **LEFT 直接展开左数组时用展开算子的左连接。** 序号是否为 NULL 区分元素和补出来的行，投影只为元素计算。补出来的行独占一个分区，任何正数上界都会留下它，所以这里不接受 OFFSET、WHERE 和 TRUE 以外的 ON。

## 接受的妥协（诚实记录）

- LEFT 下的非等值相关条件，以及读左列的排序键，返回 NOT_SUPPORTED。Trino 484 同样拒绝。
- LEFT 下先取行再连接，没有匹配左行的分区也要排序。
- 每个 LATERAL 都预先绑定 `uuid`、`row_number` 和 `rank`，不论是否用到。绑定只发生在分析阶段。

## 何时重新评估

- 测量显示 LEFT 下无匹配分区的排序占主要开销，或者用户需要 LEFT 下的非等值取行。
