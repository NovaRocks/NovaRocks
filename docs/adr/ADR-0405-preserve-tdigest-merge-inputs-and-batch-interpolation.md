---
id: ADR-0405
title: "Preserve TDigest merge inputs and batch interpolation"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
related: [ADR-0309, ADR-0364, ADR-0403]
date: 2026-12-26
provenance:
  - "TRC-11-21, Trino 484 TDigest aggregation, conversions and quantiles"
code-anchors:
  - "novarocks/scalar/functions/src/aggregate_values/public_tdigest.rs (PublicTDigest)"
  - "novarocks/scalar/functions/src/aggregate_values/public_tdigest/quantile.rs (values_at_iter)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_public_tdigest.rs (State)"
  - "novarocks/scalar/digest-functions/src/tdigest.rs (register)"
  - "novarocks/scalar/functions/src/authoring/row.rs (tdigest_prefix)"
---

## 问题

同一份摘要既可合并，也可单查或批量查询。怎样在显式二进制存取、分布式合并和批量插值之间保留可观察的行为？

## 背景与执行事实

Trino 484 在 CAST 时解码 TDigest。首个非空输入成为合并的初始状态，携带自己的压缩参数。有效的零质心摘要仍有类型和参数。分位数组先核对顺序，再由一次批量查询共享质心游标。对 3 和 7 各给权重 1.5，单查 0.6875 得 7，依次查 0.5 与 0.6875 得 5 和 6.5。

## 考虑过的选项

沿用内部百分位聚合的格式会暴露私有阶段约定。预建默认摘要再合并会改变外来压缩参数。逐个调用单分位函数会在每个位置重新检查尾部边界。三种方式都会改变用户可观察的结果。

## 裁决

- 使用独立名义类型。CAST 在转换点检查格式与长度，导出仅保留有效前缀。TRY_CAST 对坏格式返回 NULL。普通 CAST 的格式错误和分位越界保留不可捕获的语义。
- 分组和窗口接管首份有效摘要，按原帧方向累计。阶段封包额外核对操作和版本。输出时压缩独立快照，后续输入可以继续使用原状态。
- 标量按选中行借用摘要。数组在宿主计量的缓冲区完成顺序与范围检查，然后一次插值。共享游标限于该行。类型绑定、错误归属与去重由所选重载决定。

## 接受的妥协

分片和相同均值的权重次序可能改变质心，跨布局不保证字节相等。独立快照需要额外内存，计量覆盖与原状态并存的时段。

## 何时重新评估

升级参考版本或修改压缩、分位插值及阶段合并时，重新核对小数权重、尾部、非默认压缩、空摘要和两端续写样本。
