---
id: ADR-0417
title: "Preserve numeric histogram compaction across window frames"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0427
    scope: "Rule 2 only. Retain each output during row advancement instead of preparing every snapshot during partition layout."
    link: "ADR-0427-advance-windows-by-row-and-frame-readiness.md"
related: [ADR-0403]
date: 2026-12-26
provenance:
  - "Trino 484 NumericHistogram and AggregateWindowFunction"
code-anchors:
  - "novarocks/scalar/aggregate-functions/src/numeric_histogram/buckets.rs (Histogram)"
  - "novarocks/scalar/aggregate-functions/src/numeric_histogram/window.rs (FrameFold)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_window_adapter_tracked/fold.rs (window_finalization)"
---

## 问题

输出选择只包含末行，或者相邻两行的窗口边界相同时，能否省去中间的直方图压缩？

## 背景与执行事实

[Trino 484 的分桶算法](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/core/trino-main/src/main/java/io/trino/operator/aggregation/NumericHistogram.java#L143-L165) 在读取时原地压缩。目标两桶，依次读入 0、2、4、3。第三行合并为 1 和 4。下一行把 3 和 4 合并为 3.5，留下中心 1、3.5。跳过第三帧压缩则得到 0、3。

负权重还会移动中心。输入 (0,-1)、(1,2)、(2,4) 的第一轮合并留下两个中心为 2 的桶，权重分别为 1 和 4。首次 MAP 只显示后一个权重 4。下一行即使边界相同，再次压缩也会把同中心权重累加成 5。

## 考虑过的选项

- **设计否决**。只为选中的行重新累积可以少存快照，但会漏掉中间帧的压缩。
- **设计否决**。用最终 MAP 回填状态可以复用输出，但会遗失重键，REAL 舍入还会改变后续计算。

## 裁决

- 每个签名单次安装。分组的部分状态保留目标桶数及 DOUBLE 中心和权重，独立校验版本与重载。最终输出时才按 DOUBLE 键覆盖同名项并按需窄化。
- 窗口在布局时沿原始帧顺序更新前缀并保存独立快照。该族在相同帧上重复输出，复用输入时只处理新增行。边界回缩、起点改变和实际排除按保留段重建。
- 按列分配器计量桶、队列、快照及 DISTINCT 元组，取消或失败时沿相同归属释放。

## 接受的妥协

分区内所有快照的空间与各帧实际桶数之和成正比。分组的分片和归并顺序可能改变近似结果。

## 何时重新评估

改变窗口选行、快照压缩或分片协议时，复测稀疏末行、同帧负权重、排除和 REAL 重键。
