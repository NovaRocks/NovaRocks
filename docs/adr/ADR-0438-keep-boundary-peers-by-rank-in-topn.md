---
id: ADR-0438
title: "Keep boundary peers by rank in TopN"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-supersedes: []
date: 2026-12-28
provenance:
  - "discussion: 2026-12-28 TRC-12-15 FETCH FIRST WITH TIES"
code-anchors:
  - "novarocks/execution/physical-plan/src/plan.rs (TopNReduction)"
  - "novarocks/execution/kernel/src/exec/operators/compiled_sort.rs (SortOperatorFactory::try_new)"
  - "novarocks/sql/planner/src/optimizer/cascades_rules/split_top_n.rs"
  - "novarocks/sql/planner/src/optimizer/cascades_rules/topn_compactness.rs (merge_one_topn)"
---

## 问题

`FETCH FIRST n ROWS WITH TIES` 要多返回与最后一行并列的所有行。并列的行可能分散在多个 Worker 上，局部 TopN 还能不能先裁剪？

## 背景与执行事实

五行按 `score DESC, tier` 排序为 (9,1)、(9,1)、(9,1)、(9,2)、(8,1)。`OFFSET 1 FETCH NEXT 1 ROW WITH TIES` 跳过一行，再返回剩下的两行 (9,1)。

普通 TopN 在每个输入上只留 `offset + n` 行，这会丢掉并列行。窗口排名的分区 TopN 已经能按 `rank` 保留候选。它以完整排序键分组，边界组整组保留，整组落到界外时才整组移除。

## 考虑过的选项

- **完整排序后由有序游标判断边界，成本否决。** 语义正确，但所有输入都要汇到一处并全部留存，还要新增一套跨页保存边界键的状态机。
- **改写成窗口 `rank()` 加过滤，未采用。** Trino 用排名算子执行，结果相同。改写后 OFFSET 仍要单独处理，因为排名只说明行在哪一组，不说明组内跳过几行。
- **TopN 按 rank 保留候选，采用。**

## 裁决

1. **保留 `rank() <= offset + n` 的行，再跳过 offset 行。** 排名从 1 起算，按全部排序键计算。被跳过的行也占名次，所以偏移落在并列组中间时，只返回该组余下的行。
2. **每一阶段都可以裁剪。** 一行在局部输入中的名次不会大于全局名次，所以局部按同一上界保留的行一定包含最终需要的行。拆分、下推过投影、UNION ALL 和左外连接的规则照常使用，并带上这个要求。
3. **并列是 TopN 的计数方式。** 物理计划用独立的 `RowsWithTies` 表示，与按分组键计数的 `GroupedStates` 互斥。
4. **裁掉并列行的优化不适用。** 内层只取固定行数时，外层不能与它合并。TopN 的边界过滤会丢掉等于边界的行，因此不生成。预聚合裁剪按分组键计数，也不使用。
5. **并列只看本层的 ORDER BY。** 缺少时报 `MISSING_ORDER_BY`，子查询内部的次序不算。
6. **行数上界不成立。** 统计沿用输入的行数，不能把 `offset + n` 当作有据的大小去选择广播。

## 接受的妥协（诚实记录）

候选的占用随边界组的大小增长。所有行都并列时等于留存全部输入，与完整排序相同。内存沿用原候选的增长登记，不够时按正常的资源错误失败，不缩短结果。

## 何时重新评估

- 若巨大的并列组成为实际瓶颈，再考虑完整排序加流式边界判断。
