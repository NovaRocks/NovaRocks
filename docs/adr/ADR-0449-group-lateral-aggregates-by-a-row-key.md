---
id: ADR-0449
title: "Group LATERAL aggregates by a key of the left row"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes: []
date: 2026-12-28
provenance:
  - "discussion: 2026-12-28 TRC-12-21 correlated LATERAL aggregates"
related: [ADR-0448]
code-anchors:
  - "novarocks/sql/planner/src/planner/logical/build/lateral/aggregate.rs (push_aggregate, decompose_aggregate)"
  - "novarocks/sql/planner/src/analyzer/resolve_from.rs (bind_lateral)"
  - "novarocks/sql/planner/src/optimizer/operator.rs (AggregateOutputLayout::determined_keys)"
---

## 问题

`o CROSS JOIN LATERAL (SELECT count(*) AS n FROM d WHERE d.k = o.k) u` 要给每个左行一个计数，没有明细的左行得到 0。ADR-0448 的改写按行工作，聚合会把不同左行的明细混在一起，两个相同的左行也会并成一组。

## 背景与执行事实

Trino 用专用算子给每个左行分配 8 字节的唯一编号，再按编号分组。NovaRocks 没有这样的算子，但有 `uuid()`。它是易变函数，优化器已经保证投影里的易变表达式不被复制、不重复求值。

## 考虑过的选项

- **新增赋键算子，否决。** 计划节点、编码、局部编译和执行端都要为一个使用者增加一种形状，得到的只是更短的键。
- **按左行的全部列分组，再补一列重复次数，否决。** 不可比较的列无法分组，后面的投影还要把重复的行展开。
- **用 `uuid()` 给左行编号，采用。**

## 裁决

1. **编号先于连接。** 左输入上的投影给每行取一个 `uuid()`，之后的连接只复制它。聚合按编号和原分组键分组。
2. **全局聚合的输入是左连接。** 没有明细的左行靠补出来的行保住自己的组。明细带一列 TRUE 标记，每个调用只收带标记的行。
3. **参数在连接之前计算。** 补出来的行不会触发参数里的错误。调用自己有 FILTER 时，参数只在 FILTER 成立时计算。
4. **左列作为分组键传出。** 编号决定它们的值。计划记录这个事实，上层不读的左列由列裁剪去掉。
5. **LEFT 右边的分组聚合先聚合再连接。** HAVING 或 ON 可能删掉一个左行的全部组，之后无法从组里找回它。相关等值条件的右侧进入分组键，等值条件和 ON 成为连接条件。
6. **LEFT 右边的全局聚合等同内连接。** 它恒有一行，ON 只决定是否把右列清空。

## 接受的妥协（诚实记录）

- 编号占 16 字节，Trino 的占 8 字节。
- 第 5 条的形状只接受等值的相关条件，参数和分组键不能读左列。没有匹配左行的组也会计算参数，可能因此报错。Trino 484 同样如此。
- 左行含有不可比较类型的列时，读左列的聚合返回 NOT_SUPPORTED，即使上层不读那一列。
- 读左列的分组集合返回 NOT_SUPPORTED。

## 何时重新评估

- 测量显示编号的宽度或随机性明显增加了交换和分组的开销，或者有更多地方需要行编号。
