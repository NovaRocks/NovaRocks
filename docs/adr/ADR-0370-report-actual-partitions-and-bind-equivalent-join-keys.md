---
id: ADR-0370
title: "Report actual partitions and bind equivalent join keys"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0405
    scope: "Comparison pairing now precedes costing and an ordinary inner join can replace a hidden probe key. Input proofs, order and partition space remain in force."
    link: "ADR-0405-bind-partition-keys-before-costing-pruned-joins.md"
date: 2026-12-22
provenance:
  - "Discussion: 2026-12-22, partition reuse in distributed SQL plans"
code-anchors:
  - "novarocks/sql/planner/src/optimizer/property.rs (PhysicalPropertySet::satisfies_in_group)"
  - "novarocks/sql/planner/src/optimizer/search.rs (SearchContext::optimize_group_uncached)"
  - "novarocks/sql/planner/src/optimizer/extract.rs (bind_partitioned_keys)"
  - "novarocks/sql/planner/src/planner/distributed/build/contract_lowering.rs (lower_hash_join)"
---

## 问题

优化器怎样报告算子的实际分区，哪些消费者可以用等价列满足分区请求？

## 背景与执行事实

哈希分区由哈希算法和有序的输入列决定。按 `a.k` 与 `b.k` 连接后，即使每行都满足
`a.k = b.k`，对一个值求哈希和依次对两个值求哈希仍是两种布局。另一个方向也成立。
按 `(k,t)` 分组时，已有的 `HASH(k)` 足以让相同组落在一起。分组并没有把 `t` 加入哈希计算。

| 阶段 | 可用事实 | 决定 |
|---|---|---|
| 属性推导 | 子节点实际分布、可见列、算子语义 | 输出还能保留哪组有序键 |
| 搜索 | 当前输入组保证的严格等价、父节点的请求 | 是否增加 Exchange 并计入候选成本 |
| 提取 | Winner 的 `child_props` 请求与 `child_outputs` 实际布局 | 按请求配对，再按实际列绑定比较 |
| 分布式构建 | 具体比较列、输入键序、哈希算法和分区空间 | 逐位校验，必要时把待交换的一侧送入已有空间 |

## 考虑过的选项

- **把等价列追加到分区键中，设计否决。** 虽然容易按列名命中，但会改变键数，无法区分单键和多键。重复位置也不能去掉。
- **在最终计划里删除冗余交换，设计否决。** 局部改写简单，却无法挽回搜索时因多计一次交换而落选的候选。
- **把父请求主动推给广播连接的探测侧，待评估。** 先分区可能减少多对多连接放大后的传输，也可能在过滤前传输更多行。连接交换两侧后还要重新确认列可见性。
- **在输入组检查，按实际布局提取，采用。** [DataFusion 的匹配][dfcheck]使用输入的等价属性，并[成对调整连接键顺序][dfpositions]。
  [StarRocks][srpairs]核对左右相同位置能否对应同一对连接键。[Trino 484][trjoin]可以按探测侧现有布局安排另一侧。
  NovaRocks 的完成计划要求比较列与分区列逐位一致，因此提取时还要替换列引用。执行端可以直接按冻结的键工作。

## 裁决

1. **只报告实际布局。** 分区或广播 Inner 继承探测侧，左右 Outer、Semi、Anti 各继承保留侧，Full Outer 不承诺分区。
   连接私有列退出作用域时放弃相关布局。单点连接仍报告 Gather。窗口和分析排序继承输入分区，只补排序也一样。
   按分组键分区的聚合把已有键逐位映射到分组输出，无法表达时放弃该保证。
2. **只在分区连接请求上代换。** 先检查原属性，再在算法兼容、键数相同的条件下逐位检查。
   换列要求当前输入组已经保证严格等价，列的比较类型一致，可空性可以不同。当前连接自身的 ON 条件不能替输入作证。
   同组所有重排候选都须落实用于代换的等式。集合运算按原列、原序精确匹配，聚合沿用自身的分组规则。
3. **比较成对移动。** 在选中计划的副本上，每个请求位置消耗一条原比较。
   更换操作数时使用实际子输出的列类型和可空性，保持匹配关系、空值安全标志、私有键与运行时过滤资格。
   缺少比较或替换列时就地报告位置。执行端不推导列等价，也不放宽分区空间校验。

## 接受的妥协（诚实记录）

搜索只复用自然提供的布局，缓存仍按组和原请求索引。即使某些外连接保留了探测侧的等式，
当前推导也不会把这些等式继续向上传播，后续连接可能多一次交换。物理分区可以保留，逻辑等式的适用范围单独决定。

## 何时重新评估

- 如果实际负载显示广播连接放大后再分区产生显著传输，比较主动下推与自然布局的成本，同时覆盖高过滤率输入和两侧交换。
- 如果外连接后反复按保留侧等价列重分区，先明确空值扩展和输出裁剪后仍成立的等式，再评估扩大传播范围。

[trjoin]: https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/sql/planner/optimizations/AddExchanges.java#L952-L1032
[dfcheck]: https://github.com/apache/datafusion/blob/3c2cd09da4ad39040ea5266b6bea59bb55d1d0cf/datafusion/physical-expr/src/partitioning.rs#L649-L663
[dfpositions]: https://github.com/apache/datafusion/blob/3c2cd09da4ad39040ea5266b6bea59bb55d1d0cf/datafusion/physical-optimizer/src/ensure_requirements/enforce_distribution.rs#L529-L554
[srpairs]: https://github.com/StarRocks/starrocks/blob/2105a4b608a84f97e1d915e104d0bb6ddcc21457/fe/fe-core/src/main/java/com/starrocks/sql/optimizer/ChildOutputPropertyGuarantor.java#L682-L721
