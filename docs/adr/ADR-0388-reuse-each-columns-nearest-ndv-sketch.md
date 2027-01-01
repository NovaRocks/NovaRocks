---
id: ADR-0388
title: "Reuse each column's nearest NDV sketch across queries, INSERT and ANALYZE"
domain: [provider-spi, sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0477
    scope: "Ruling 5, which neither merged nor copied the sketch of a column whose type changed, and the compromise about gaps in that type check."
partially-supersedes:
  - id: ADR-0080
    scope: "The relation between a metric's rows and the queried rows, and the rule that admits only an identical relation."
    link: "ADR-0080-statistics-evidence-four-dimension-model.md"
  - id: ADR-0081
    scope: "The 64-snapshot bound, the set relation on every metric, and the cost note that each ancestor with statistics needs a Puffin read."
    link: "ADR-0081-statistics-are-versioned-and-may-be-stale.md"
  - id: ADR-0136
    scope: "Merging collect-on-write sketches only with those of the exact parent snapshot."
    link: "ADR-0136-ordinary-aggregate-statistics-dataflow.md"
  - id: ADR-0377
    scope: "Ruling 1, for NDV only: grounded rows may rest on an NDV measured on an earlier snapshot."
    link: "ADR-0377-qualify-broadcast-by-grounded-build-size.md"
date: 2026-12-24
provenance:
  - "discussion: 2026-12-22 to 2026-12-24, Iceberg column statistics after row-level DML and single-column ANALYZE"
code-anchors:
  - "novarocks/connector/iceberg/src/statistics_ancestry.rs (observe_ancestor_ndv_from_metadata, resolve_summary_ndv_from_metadata, reusable_sketches)"
  - "novarocks/sql/planner/src/planning/dml.rs (evidence_to_base_statistics)"
  - "novarocks/connector/iceberg/src/commit/write_stack/control/incremental_statistics.rs (columns_to_compute, artifacts_for_staged_metadata)"
  - "novarocks/connector/iceberg/src/catalog_control/statistics/publication.rs (retained_sketches)"
---

## 问题

一列的 NDV 登记在旧快照上，之后表又被 DELETE、UPDATE、MERGE 或其他引擎改过。查询还能不能用它，下一次 INSERT 该和哪一份摘要合并，只统计部分列的 ANALYZE 又怎样不丢掉其他列？

## 背景与执行事实

Iceberg 的 NDV 来自 Puffin 文件中的 Theta 摘要。一个快照最多登记一个统计文件，后登记的替换先登记的。行级 DML 会产生新快照，但不写摘要。

改动前有三处中断。

1. 优化器只采用与被查询快照行集合相同的 NDV。删除一行之后，沿祖先找到的值会被丢弃，连接和分组退回默认估算。
2. INSERT 只与直接父快照的摘要合并。中间隔一次行级 DML，新摘要就无从合并，算完又被丢掉。
3. `ANALYZE ... WITH (columns = ...)` 登记的新文件只含所选的列，同一快照上其他列的摘要随旧文件一起被替换。

摘要登记的字段编号和 NDV 都在表元数据里，查找不需要打开 Puffin 文件。行数、空值数和上下界始终来自被查询快照自己的 manifest，会来自旧快照的只有 NDV。

## 考虑过的选项

- **只在中间全是追加时采用旧 NDV，设计否决。** DELETE、UPDATE 和 MERGE 之后仍然没有估计，问题还在。
- **按删除的行数修正旧 NDV，设计否决。** 从行数推不出一个值是否已经消失，没有可信的修正方法。Trino 也不修正。
- **行级 DML 提交时把旧统计文件复制到新快照，设计否决。** INSERT 不用往前找，但每次行级 DML 都多一次文件复制，其他引擎的写入仍会造成中断。
- **只看最近的一个统计文件，设计否决。** Trino 484 这样做，前提是每个文件都包含所有仍然有用的列。Iceberg 的 Spark 统计过程只写所选的列，这个前提对外来文件不成立。Impala 按列取最近的一份。
- **部分列 ANALYZE 重算所有列，设计否决。** 用户指定列，就是为了不为其他列付出扫描和计算。
- **继续推导并保存行集合关系，设计否决。** 放宽 NDV 之后没有消费者用它决定取舍，每列仍要沿历史推导一遍。

## 裁决

1. **一条按列查找的规则。** 从指定快照沿父快照向前，每列各取最近的一份已登记摘要，用稳定的字段编号匹配。查找只读已加载的元数据，不设快照个数上限。优化器、`SHOW STATS`、INSERT 和 ANALYZE 共用同一次遍历。
2. **优化器采用旧 NDV。** 不论登记在哪个祖先上都采用，按当前行数封顶，置信度为估计值。其他指标仍须描述被查询的快照。
3. **INSERT 按列合并。** 表为空或整表重写时，为所有支持的列计算摘要。其余情况只为找得到可合并摘要的列计算，提交时在本次尝试的元数据上重新查找再合并。物化视图的增量刷新只看基准快照自身，因为它加载的历史随 catalog 而异，不为估计值多加载历史。
4. **ANALYZE 保留没有重算的列。** 写新文件时，把这些列最近的旧摘要原样复制进去。
5. **列类型变过的摘要不合并、不复制。** 登记快照中的类型与目标类型不同，同一个数会被算成两个值。查询仍可把它的 NDV 当作估计。
6. **统计不再带行集合关系。** 每项指标保留登记它的版本、来源和数值性质。依赖精确计数的物化视图判断继续核对这三项。
7. **已登记却读不到的旧摘要会使语句失败。** INSERT 和部分列 ANALYZE 在发送提交之前报错，写明文件路径。文件里缺少已登记的列也按此处理。执行不带 `columns` 的 ANALYZE 可以恢复。

## 接受的妥协（诚实记录）

- **旧 NDV 会偏离当前数据。** 删除之后偏高，未计入的新值会让它偏低。合并后的摘要登记在新快照上，看不出其中含有旧数据。只有重新执行 ANALYZE 能纠正。
- **旧 NDV 参与自动广播的判断。** 连接估算除以较大的 NDV，偏高时会低估连接结果。分组估算取 NDV 与输入行数中较小的一个，偏低时会低估分组结果。两者都可能让大小估低，从而广播较大的一侧。执行仍受查询内存限制约束，Trino 484 使用同样的旧值。
- **INSERT 和部分列 ANALYZE 可能读到更早的文件。** 文件损坏，或刚查到就被快照过期删除时，语句会失败，表保持不变。
- **并发 ANALYZE 仍有替换窗口。** 两条语句几乎同时为同一快照登记不同的列，REST 提交协议没有相应的前提条件，后提交的会替换先提交的。Trino 有同样的窗口，不为估计值加锁。
- **类型检查有盲区。** OPTIMIZE 会把改类型之前的摘要登记到新快照，快照也可能没有记录 `schema-id`。这时合并会把同一个数算两次，最多多算一倍。
- **带删除的增量刷新之后，物化视图的 NDV 停止更新**，直到下一次全量刷新。查询仍可使用更早的值。

## 何时重新评估

- 有可复现的计划和执行证据表明，旧 NDV 反复造成广播误选或明显变差的连接次序时，评估按新旧程度降低置信度。
- 出现能利用“偏多”或“偏少”方向的估算方法时，重新考虑保存行集合关系。
- 历史很长的表上，遍历元数据成为可测量的规划开销时，考虑在加载元数据时建立按列索引。
- Iceberg 提供统计文件的提交前提条件时，用它消除并发 ANALYZE 的替换窗口。
- 其他引擎开始写入多字段或非 Theta 的摘要时，扩大 ANALYZE 的保留范围。
