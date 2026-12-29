---
id: ADR-0439
title: "Sample rows with a filter at the relation"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes: []
date: 2026-12-28
provenance:
  - "discussion: 2026-12-28 TRC-12-16 TABLESAMPLE BERNOULLI"
code-anchors:
  - "novarocks/sql/planner/src/analyzer/sampling.rs (analyze_sampled_relation)"
  - "novarocks/sql/planner/src/analyzer/constant_expression.rs (bind_sample_percentage)"
  - "novarocks/sql/planner/src/compiler/relation_arguments.rs (RelationArgumentPass)"
---

## 问题

`t TABLESAMPLE BERNOULLI (50)` 让每一行各自以 50% 的概率留下。计划里要不要为它新增一种抽样节点？

## 背景与执行事实

`s TABLESAMPLE BERNOULLI (50) JOIN r` 中，一条左行被留下，就保留它的全部匹配。把抽样移到连接之后，每条匹配各自去留，结果的含义就变了。

优化器已经不会移动、合并或复制含易变函数的过滤，连接重排、聚合下推和物化视图改写也都在这类过滤处停下。

## 考虑过的选项

- **为抽样新增逻辑和物理节点，未采用。** 每条优化规则都要认识新节点，而它需要的限制与易变过滤相同。
- **按行内容哈希取样，否决。** 结果可以重复，但内容相同的行会一起去留，不是逐行独立。
- **在关系上加 `random() < p` 过滤，采用。** Trino 484 也把 BERNOULLI 实现成这样的过滤。

## 裁决

1. **抽样是所在关系上的易变过滤。** 分析后的 `Relation::Sampled` 沿用输入的名字和列。生成逻辑计划时，它变成紧贴输入的 Filter，此后不再有抽样专用的节点或规则。
2. **行过滤和列掩码先于抽样。** 它们属于被抽样的关系，未授权的行不参与抽取。
3. **比例是这条语句的常量。** 它与 `sequence` 的参数走同一条关系参数请求，在分析时求值一次。0 得到恒假过滤，100 直接使用输入。
4. **任何比例都算易变。** 端点也会绑定随机函数，所以物化视图能否使用一个定义，不随比例的取值变化。
5. **CTE 内的样本由各引用共享。** 这来自已有的共享求值，见 [ADR-0269](ADR-0269-cte-multicast-freezes-exact-branches.md)。写在引用上的抽样各自独立。

## 接受的妥协（诚实记录）

- 抽样不减少读取量。每一行都要读出，再比较一次随机数。
- Trino 按引用展开 CTE，所以同一语句在两端可能得到不同的联合概率。用户指南写明了这一点。
- 比例的计算不接受易变函数以外的副作用，但允许随机函数，这与 `sequence` 的参数一致。

## 何时重新评估

- `TABLESAMPLE SYSTEM` 按数据段取舍，不沿用这种过滤，见 [ADR-0440](ADR-0440-sample-data-splits-before-assignment.md)。
