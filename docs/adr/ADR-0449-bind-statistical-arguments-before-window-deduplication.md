---
id: ADR-0449
title: "Bind statistical arguments before window deduplication"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
related:
  - "ADR-0364-preserve-grouping-before-pruning-aggregate-order.md"
  - "ADR-0430-count-distinct-values-in-retained-window-frames.md"
date: 2026-12-29
provenance:
  - "Trino 484, e2d50bb733e193607c44be84ad80ce2430ba1d01, VarianceState, CovarianceState, CorrelationState and single-node statistical window probes"
code-anchors:
  - "novarocks/sql/planner/src/analyzer/resolve_expr.rs (statistical_aggregate_target)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_basic.rs (BasicComputation::update, BasicComputation::float_result)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_basic/window.rs (FrameFold for BasicKernel)"
---

## 问题

不同整数在转换为浮点后可能相同。统计窗口先在哪里选择实参类型，按什么单位去重，移出旧样本时如何保持数值次序？

## 背景与执行事实

Trino 484 对整数对 (16777216,0)、(16777217,0) 计算去重样本协方差时选择 REAL。两对转换后相同，样本数为一，结果为空。显式转为 DOUBLE 后有两个样本，协方差为零。单列 BIGINT 则有直接重载。9007199254740992 和 9007199254740993 判重后保留两个样本，即使两数在计算均值时已无法用 DOUBLE 区分。

## 考虑过的选项

- 在聚合内部先把所有数值转为 DOUBLE 会改变单列 BIGINT 的有效样本数，也会绕过二元 REAL 的舍入。
- 只维护每个键的出现次数可以回答去重计数，首个代表移出时无法确定其他代表相对它的计算次序。
- 维护有序代表并在必要时重新计算，可以沿用现有窗口的分区、内存和取消机制。

## 裁决

分析器为单参选择 BIGINT 或 DOUBLE，为二元实参共同选择 REAL 或 DOUBLE。已校验的函数内排序按重载语义裁剪，OVER 顺序仍决定帧。普通统计和 DISTINCT 统计共用数值更新和结果构造。原声明为 DOUBLE 的视图按既有赋值规则检查，扩大输出不会改变实参判重。

窗口使用现有受计量的 FrameFold。按绑定后 SQL 参数的原始次序判重，统计函数跳过不完整的对。按序追加时只计算新的代表。帧左端改变、截短或出现排除时按保留行顺序重建。协方差把 SQL 第一列视为因变量，第二列视为自变量，更新时使用旧的自变量均值和新的因变量均值。内部用 DOUBLE，相关系数在转为公开类型前判断有限性。

## 接受的妥协（诚实记录）

窗口保留代表位置和比较所需的分区输入。宽滑动帧可能反复读取重叠部分。分布式分组的部分状态合并顺序可能改变末位舍入。

## 何时重新评估

若滑动统计的扫描量或分区驻留成为实际瓶颈，再测量其他状态组织方式。调整仍须覆盖大整数、首个代表离窗、空帧和非有限值离窗后的恢复。
