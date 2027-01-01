---
id: ADR-0473
title: "Freeze Iceberg file layout and rewrite scope"
domain: [provider-spi, table-maintenance]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0251
    scope: "Deferred file sorting and filtered OPTIMIZE, and equality deletes across partition specs"
    link: "ADR-0251-iceberg-maintenance-commits-by-operation.md"
partially-superseded-by:
  - id: ADR-0482
    scope: "Decision 2 where each input page is sorted alone and an inversion between pages always opens a file."
    link: "ADR-0482-sort-buffered-pages-before-writing-iceberg-files.md"
date: 2026-12-31
provenance:
  - "discussion: 2026-12-31 Iceberg write layout and scoped optimization"
related: [ADR-0235, ADR-0262, ADR-0387, ADR-0472]
code-anchors:
  - "novarocks/connector/iceberg/src/commit/file_layout.rs (FileLayout)"
  - "novarocks/connector/iceberg/src/commit/data_writer/sorted_runs.rs (FileSort)"
  - "novarocks/connector/iceberg/src/distributed_rewrite/selection.rs (Selection)"
  - "novarocks/connector/iceberg/src/distributed_rewrite.rs (select_removals)"
  - "novarocks/connector/iceberg/src/commit/dependency/rewrite_files.rs (EqualityScope)"
---

## 问题

同一张表可以有多个写者，也能在一次整理时临时换序。清单中的排序号应由谁确定？若只整理文件 A，读 A 时应用了与 B 共享的删除记录，提交能撤下哪些条目？

## 裁决

1. FE 中的 Iceberg Connector 用写入所依据的表定义、目录设置、会话值和本次排序参数生成数据文件的写出设置。省略排序沿用表顺序，空数组明确关闭。只有完全执行一个已登记的顺序才标记该 ID。压缩、Bloom 列、对象路径和排序一起交给各 Worker。清单从实际文件回执取得排序号。
2. 各写者按分区维护最后一个排序键，ROW 叶子沿父级有效性逐层取值。对输入批次使用受计量的排序与整行重排。若下一批第一行会破坏顺序，先关闭原文件。单个文件可以跨行组，同一分区的多个文件之间不保证全序。
3. 普通表 OPTIMIZE 只接受可以整文件执行的条件。原快照中的每份 DATA 清单都贡献分区定义，包括只有已删除条目的清单。按源列的完整域检查各定义，应用路径和分区条件后再按需读取修改时间。无法证明整文件选择时拒绝执行。文件大小阈值仅用于选择输入。
4. 读取保留每个数据文件适用的全部删除。按路径或时间限定时，保留可能共享的删除文件，随选中数据文件撤下的删除向量按引用文件、路径、偏移和长度识别，不增加显式移除计数。按完整分区整理时仍保留全局等值删除。整个操作只提交一次。
5. 继续用原始快照的序列号发布。跨分区定义时，沿用每轮提交前对并发新增且仍存活的等值删除的检查，同时考虑原分区和输出分区。可能改变适用范围时返回冲突。

## 影响

倒序输入可能造成更多小文件。该取舍避免全局排序和跨写者合并，后续可以在同一资源契约下归并有序段。按修改时间筛选会产生逐文件元数据请求。只按路径整理可能保留已不再命中任何行的共享删除文件。历史快照引用的物理对象仍按既有回收流程处理。

## 依据

- [Trino 484 的文件选择和删除处理](https://github.com/trinodb/trino/blob/484/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/IcebergSplitSource.java#L362-L457)
- [Trino 484 的排序字段绑定](https://github.com/trinodb/trino/blob/484/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/IcebergPageSink.java#L745-L776)
- [Iceberg 的删除适用性](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/format/spec.md#L1083-L1089)
