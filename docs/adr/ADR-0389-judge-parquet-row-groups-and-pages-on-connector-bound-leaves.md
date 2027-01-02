---
id: ADR-0389
title: "Judge Parquet row groups and pages on Connector-bound leaves"
domain: [provider-spi]
status: active
supersedes: []
partially-supersedes: [ADR-0089]
superseded-by: null
date: 2026-12-25
provenance:
  - "discussion: 2026-12-24 one static condition for Parquet row groups and pages"
  - "reference: Trino 484, DataFusion"
code-anchors:
  - "novarocks/connector/iceberg/src/typed_read/schema_binding.rs (IcebergSchemaBinding::leaf_predicates)"
  - "novarocks/storage/fs/src/predicate.rs (ParquetLeafPredicate)"
  - "novarocks/storage/fs/src/physical_reader/parquet/leaf_facts.rs (LeafTranslation, LeafFacts)"
  - "novarocks/storage/fs/src/physical_reader/parquet/page_index.rs (PageIndexLeaves, IndexedFooter, page_rows)"
  - "novarocks/connector/iceberg/src/typed_read/page_source.rs (SplitReadPlan)"
  - "novarocks/storage/fs/src/physical_reader/parquet/leaves.rs (ParquetLeafFooter, ParquetLeafReader)"
  - "novarocks/connector/hive/src/read/pages/dynamic.rs (Projection::leaf_predicates)"
---

## 问题

一个列条件应当用 Parquet 文件中哪个叶的统计来判断？行组选择、页索引加载和页选择怎样分工，才能不漏行，又不为没有收益的页索引付出读取？

## 背景与执行事实

Iceberg 按字段 ID 识别列，文件按自己的 schema 保存叶。两边的名字可以相同而含义不同，读出的值也可以与存储的值不同。

| 列的来源 | 文件里的统计能否说明读出的值 |
|---|---|
| 文件中按字段 ID 或名称映射绑定到的顶层列 | 能 |
| 改名后的列，或删除后以旧名重新加入的列 | 前者仍是原字段，后者是新字段，与旧列的统计无关 |
| 初始默认值、补出的 NULL、身份分区常量 | 文件里没有对应的叶 |
| 存储的行谱系列 | 不能。存储的 NULL 读出来是由文件继承的值 |

静态条件以 `Domain` 表示，含多段区间和 NULL 许可。`Domain::judge_bounds` 一次定位即可得出两个结论：统计范围与条件是否相交，是否被条件完全包含。

ColumnIndex 保存每页的上下界和 NULL 情况，OffsetIndex 保存每页的位置和首行。两者都按叶排列，同一行组中不同列的页边界一般不同，因此页号不能跨列使用，行范围可以。

## 考虑过的选项

- **由 FS 按字段 ID 和列名自行查找叶。设计否决。** 接口简单，但 FS 不知道字段是否换过代，也不知道读出值与存储值是否相同。按名称后备会把重新加入的列对到旧列的统计上。
- **把条件的上下界拆成比较谓词交给 FS。设计否决。** 多段区间只剩外包范围，NULL 许可丢失，也得不出“已完全包含”的结论。
- **打开文件时总是加载页索引。成本否决。** 实现最简单，与 Trino 484 打开读取器时的做法接近。代价是统计已证明整组满足条件时仍要读索引、逐页判断。
- **各 split 只加载自己行组的索引。待评估。** 大文件首次加载更轻。索引在文件中连续存放，多个 split 会反复读取相邻的同一段，每个 split 还要持有一份页脚。
- **Connector 交叶序号和完整的列条件，FS 先选组，需要时按列加载索引。** 采用此方案。加载时机与 DataFusion 相同，按列加载和逐列取交与 Trino 484 相同。

## 裁决

1. **叶由 Connector 决定。** Connector 以本次读取的列绑定为准，把叶序号和完整的 `Domain` 交给 FS。FS 不按字段 ID 或名称查找叶。
2. **读出值与存储值可能不同的列不交叶。** 默认值、补出的 NULL、分区常量、元数据列和行谱系列都属于这一类，由逐行检查负责。新增列来源时先回答这个问题，再决定是否交叶。
3. **行组和页共用一套判断。** `LeafTranslation` 负责界是否可用以及如何换算，`LeafFacts` 用同一次定位得出相交与包含。界缺失或不可用时只放开该侧，NULL 事实独立判断。两侧界都可用而下界大于上界时，按文件损坏上报。
4. **先选组，再决定是否查页。** 只有选中的行组里仍有未被完全包含的条件列，且文件登记了索引，才加载。加载对象是条件叶的 ColumnIndex，以及条件叶和投影叶的 OffsetIndex。结果随页脚缓存，由同一文件的各个 split 共用，加载失败时整组读取。
5. **每列独立给出行范围。** 各列在自己的页边界上得出行范围后再取交。缺索引只影响该列。交集为空时跳过整个行组，不解码任何列。
6. **预取沿同一组候选推进。** 首段预取、后继预取和正式读取都使用静态条件选中的行组，绑定结果在一个 split 内共用。运行时过滤器仍在打开每个行组前单独判断。

[ADR-0089](ADR-0089-predicate-page-pruning-at-fs-reader-open.md) 中页选择归 FS、页号不进入 Connector 载荷和线路格式、裁剪不代替逐行检查三条规则继续有效。它的“字段 ID 优先、名称绑定为后备”由第 1、2 条替代，显式选页入口已无调用方并随本条退出。

### Hive 保留物理叶和行位置

协调器通过 `freeze_read_execution` 将六个允许会话覆盖的 Parquet 设置固定在扫描关系上。Worker 直接使用这六项，文件尾、页大小和范围合并参数仍取自角色本地目录。

Hive 在打开文件时把静态必要条件与当时已知的动态条件取交。先按首个物理列的有效起点决定行组属于哪个 Split，再绑定条件。过滤列和投影列都按本文件的叶序号读取。Hive 每次打开保留自己的页脚，沿用同一套页索引行范围判断。未提供可选索引时读取相应列，实际读取失败仍交付原错误。Iceberg 的检查结果复用和删除行判断沿用原路径。

只有能精确解释物理值时，才使用离散条件探测 Bloom 或检查全字典编码的行组。可能有 NULL 且条件允许 NULL 时，这两项无法排除行组。对每个保留的区间，非重复列可根据自己的页偏移省去整页读取，重复列沿记录边界推进。所有列交付时使用同一原始行位置。即使投影为空，仍按相同区间计行。

Parquet 60.2 的 Arrow `RowFilter` 接受转换后的批次，不能把执行器完成授权和残余判断后留下的位置交给原始叶读者。直接改走 Arrow 也会丢失 Hive 用来处理远期 INT96 和祖先空值的原始表示。保留按区间解码，待正式接口能传递剩余位置后再评估逐行读取。该版本物理列解码器也未提供按配置选择向量化分支的接口。两项配置均不注册。

## 接受的妥协（诚实记录）

- **一次加载覆盖整个文件的所有行组。** 只读一个行组的 split 也要付出整份索引的解析和内存，换来同一文件只加载一次，以及页脚不必按 split 复制。
- **没有排序声明时仍使用数值、日期和时间的界。** Parquet 规范认为此时界的含义未定义。这些类型只有一种通行的比较次序，Trino 写出的文件也不带声明，放弃它们会使这些文件失去裁剪。代价是信任写入方按有符号次序统计。文本没有这个前提，只在声明为无符号次序时使用，位置删除文件的路径和 Hive 可按原值读取的字符串可用这类行组边界。
- **只为顶层列交叶。** 嵌套字段即使有统计也由逐行检查处理。这是实现成本的取舍，不是原理限制。
- **行谱系列完全不参与裁剪。** 某个文件里这两列若没有 NULL，统计其实可用。为它单设一条规则的收益目前没有依据。

## 何时重新评估

- 测量表明大文件的索引加载或留存成为开销时，评估按 split 加载。
- 条件经常落在嵌套字段上，且逐行检查占比明显时，把交叶扩展到可证明没有外层 NULL 干扰的嵌套叶。
- 按 `_last_updated_sequence_number` 读取增量成为常用负载时，评估由文件的继承值与存储统计合并得出范围。
- 主要写入方普遍带上排序声明后，可以取消对无声明文件的信任。
