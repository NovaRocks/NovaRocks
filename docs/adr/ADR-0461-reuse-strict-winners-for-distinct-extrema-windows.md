---
id: ADR-0461
title: "Reuse strict winners for DISTINCT extrema windows"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
related:
  - "ADR-0259-trino-aggregate-state-and-published-semantics.md"
  - "ADR-0364-preserve-grouping-before-pruning-aggregate-order.md"
  - "ADR-0430-count-distinct-values-in-retained-window-frames.md"
date: 2026-12-29
provenance:
  - "Trino 484, e2d50bb733e193607c44be84ad80ce2430ba1d01, BooleanAndAggregation, MinByAggregationFunction and MaxByAggregationFunction"
code-anchors:
  - "novarocks/scalar/aggregate-functions/src/aggregate_by_core.rs (admit_candidate)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_basic.rs (BasicOperation::boolean)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_extrema_owner/row.rs (Winner::consider)"
---

## 问题

`max_by(DISTINCT v,k)` 的载荷可以是 NULL，也可能很长。窗口滑动时，同一个参数对在新帧中的首次出现位置会改变。如何保留正确的胜者并避免复制所有载荷？

## 背景与执行事实

Trino 484 的 BY 只在键严格胜出时更新。三行窗口依次读入 (A,9)、(B,9)、(A,9)、(C,3)，第一个 A 离开后 B 获胜。若在整个分区里只保留某一台 9 分设备，就会丢失这个变化。

## 考虑过的选项

按完整参数对维护去重集合可直接筛选代表，但需要按不同载荷的总大小保留键。对具有幂等性的折叠，可以在原始输入上得到相同的结果。

## 裁决

FE 保留 DISTINCT，在普通重载绑定与调用排序分析后检查实参的可比较性。极值键还要能排序。调用内无效排序的裁剪遵守分组检查，OVER 的排序和帧不受影响。`every` 与 `bool_and` 共用布尔运算。

BE 在当前帧的保留段上按序折叠。布尔状态只需知道是否出现有效输入及其逻辑结果。单参极值和 BY 均只接受严格改进。再次出现的同一参数或参数对与先前的键并列，此时胜者至少与先前的键一样好。因此重复输入不能改变胜者或其原始表示。BY 跳过 NULL 键，键有效时同时保留胜者和允许为空的值。普通求值、失败和资源归属沿用原路径。

## 接受的妥协（诚实记录）

可追加的帧复用先前状态。代表离开、排除变化等情况按保留段重建。宽滑动帧会重复读取输入。同伴行的未指定顺序不附加稳定性保证。

## 何时重新评估

若新重载中相同键可能比较出不同次序，或并列时后者可以替换前者，须重新验证上述条件。未证明等价的重载按完整参数选择代表。
