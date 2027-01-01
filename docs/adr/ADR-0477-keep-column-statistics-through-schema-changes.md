---
id: ADR-0477
title: "Keep column statistics through schema changes"
domain: [provider-spi, sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0388
    scope: "Ruling 5, which neither merged nor copied the sketch of a column whose type changed, and the compromise about gaps in that type check."
    link: "ADR-0388-reuse-each-columns-nearest-ndv-sketch.md"
date: 2026-12-31
provenance:
  - "discussion: 2026-12-29 to 2026-12-31, ANALYZE and INSERT statistics after ALTER TABLE, compared with Trino 484"
related: [ADR-0136, ADR-0388]
code-anchors:
  - "novarocks/connector/iceberg/src/statistics_ancestry.rs (reusable_sketches)"
  - "novarocks/connector/iceberg/src/catalog_control/statistics.rs (collection_session_borrowed)"
  - "novarocks/connector/iceberg/src/catalog_control/statistics/publication.rs (retained_sketches)"
  - "novarocks/connector/iceberg/src/typed_boundary.rs (table_handle_for_version)"
  - "novarocks/connector/types/src/read_selection.rs (ConnectorReadRelationVersion::SnapshotInSchema)"
  - "novarocks/connector/api/src/connector/statistics.rs (StatisticsReadVersion)"
---

## 问题

加列和改列类型只改表定义，不产生新快照。这时 ANALYZE 该按哪份表定义选列和读数据，改类型之前的 NDV 摘要还能不能继续使用？

## 背景与执行事实

一次 ANALYZE 涉及两份可能不同的表定义。

| 表定义 | 来源 | 与另一份的差别 |
| --- | --- | --- |
| 快照的 | 写入该快照时的 `schema-id` | 可能还有已删除的列，缺少后来新增的列 |
| 当前的 | 语句解析表时的 `current-schema-id` | 可能已换类型，也可能有快照里没有的列 |

- Iceberg 按字段编号读旧文件。文件里没有的列取该列的初始默认值，没有默认值时为 NULL。旧类型的值按新类型读出。
- 元数据保留表用过的每一份定义，可以按编号取回。
- ANALYZE 先选列，再打开扫描，两次各自加载表。其间别的写入者可以再改表定义。
- Theta 摘要对值的 Iceberg 字节做哈希。INTEGER 是 4 字节，BIGINT 是 8 字节，REAL 与 DOUBLE 同理，所以同一个数在两种类型下是两个值。DECIMAL 用最短的补码字节，增大精度不改变哈希。
- `FOR VERSION AS OF` 按快照的定义展示结果。ANALYZE 需要的是同一批行，另一份列定义。

## 考虑过的选项

- **按快照的定义选列，设计否决。** 新增的列要等下一次写入之后才能统计，改过类型的列会按旧类型计算。
- **丢弃类型变过的摘要，设计否决。** 改一次类型，这一列就停止更新，直到有人重新执行 ANALYZE。Trino 484 只按字段编号匹配，直接合并。它得到的偏差有上限，比没有新估计更有用。
- **合并时把旧摘要换算到新类型，设计否决。** 摘要只存哈希，原值无法恢复。
- **让 `FOR VERSION AS OF` 的读取改用当前定义，设计否决。** 这会改变历史查询的列。
- **打开扫描时取当时的当前定义，设计否决。** 选列之后如果又有人改表，扫描的列和已选的列对不上。
- **保留摘要时只看当前定义，设计否决。** Trino 这样做时会丢掉另一份定义中的列，用户没有指定的列也因此失去 NDV。

## 裁决

1. **选列用语句解析到的定义。** ANALYZE 的默认列、显式列和值类型都来自这份定义，行来自语句锁定的快照。
2. **表定义编号随快照编号一起传递。** 选列的结果以 `StatisticsReadVersion` 给出两个编号，扫描以 `SnapshotInSchema` 请求“快照 s 的行，按定义 k 读取”。打开扫描时按编号取回定义，不取当时的当前定义。
3. **`SnapshotInSchema` 只用于 ANALYZE。** 历史查询仍用 `SnapshotId`。元数据表读取拒绝新请求。
4. **旧摘要只按字段编号匹配。** 登记摘要的快照仍须在已加载的元数据里。INSERT 的合并和 ANALYZE 的保留共用这条规则。
5. **ANALYZE 保留两份定义中的列。** 没有重算的列，只要出现在被测快照的定义或当前定义里，就原样复制最近的摘要。两份定义都没有的列不再保留。

ADR-0388 的其余裁决继续有效。

## 接受的妥协（诚实记录）

- **改类型后直接写入可能重复计数。** INTEGER 改 BIGINT、REAL 改 DOUBLE 之后，旧值以新类型再次写入会算成另一个值，最多多算一倍。`SHOW STATS` 仍按行数和整数范围封顶。重新执行 ANALYZE 可得到按新类型计算的值。Trino 484 有同样的偏差。
- **只统计部分列时比 Trino 多保留一些列。** 新增的列已有摘要，而当前快照还没有这一列时，Trino 会丢掉它，NovaRocks 保留。代价是多复制几份摘要。
- **读取请求多一种取值。** 每个解释读取版本的地方都要区分它。

## 何时重新评估

- 有计划和执行证据表明，改类型后的重复计数造成明显变差的连接次序或广播误选时，考虑在登记里记下摘要的类型，并降低这类 NDV 的置信度。
- Iceberg 规定了统计摘要在类型变化后的处理方式时，按规范调整。
- 其他语句也需要按指定的定义读取旧快照时，复核 `SnapshotInSchema` 是否仍只用于 ANALYZE。
