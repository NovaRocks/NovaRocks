---
id: ADR-0406
title: "Preserve SetDigest sampling and merge order"
domain: [sql-compiler, pipeline-execution]
status: active
supersedes: []
superseded-by: null
related: [ADR-0309, ADR-0403, ADR-0405]
date: 2026-12-26
provenance:
  - "TRC-11-22, Trino 484 SetDigest aggregation, conversions and similarity"
code-anchors:
  - "novarocks/scalar/functions/src/aggregate_values/public_setdigest.rs (PublicSetDigest)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_public_setdigest.rs (State)"
  - "novarocks/scalar/digest-functions/src/setdigest.rs (register)"
  - "novarocks/sql/planner/src/agg_mergeability.rs (MakeSetDigest)"
---

## 问题

分片上的摘要什么情况下可以先局部合并？对外来字节，何时需要验证整个对象？

## 背景与执行事实

Trino 484 的 SetDigest 包含 HyperLogLog 和有序样本。构造时默认采样 8,192 个有符号哈希键，单键频次饱和到 32,767。到达样本容量时，基数从键数切换到估计值。Jaccard 只看样本并集的有序前缀，两份未满样本的交集则直接计数。

## 考虑过的选项

所有合并均拆分会改变异容量样本的剪枝。举例来说，首份摘要容量为 2，后两份容量为 1 和 2。若后两份先合并，可能丢掉原本应进入首份的第二个键。若在转换时解码整个对象，损坏的样本会阻止提取完好的 HyperLogLog。

## 裁决

- 构造使用固定参数，允许分阶段汇总，阶段间校验标签、存在标记与容量。DISTINCT 保留 SQL 等价类中首个输入的物理值。
- 合并接管首个非空摘要的容量和精度，以单阶段消费外来输入。移动窗口失去前缀时按保留下来的行重建。去重键和样本共享分组分配器。
- 显式 VARBINARY 转换只传递字节，提取 HyperLogLog 只读必要的头和片段。合并和标量观察按需解码完整样本。选择行之外不解码。
- 样本满时按原算法计算交集，先保留两侧基数，再用合并后的基数乘相似度，舍入后以上述两者的较小值为上限。

## 接受的妥协

单阶段合并增加跨节点传输量。异容量摘要依赖接收次序。摘要只保留哈希和饱和后的频次，无法逆推出原始样本。

## 何时重新评估

修改公开格式、输入物理类型、分片条件或样本算法时，重测跨端续写、异容量合并、容量边界与移动窗口。
