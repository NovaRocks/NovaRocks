---
id: ADR-0482
title: "Sort buffered pages before writing Iceberg files"
domain: [provider-spi, table-maintenance]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0473
    scope: "Decision 2 where each input page is sorted alone and an inversion between pages always opens a file. Bound file settings, whole-file selection and removal rules remain."
    link: "ADR-0473-freeze-iceberg-file-layout-and-rewrite-scope.md"
date: 2027-01-01
provenance:
  - "discussion: 2027-01-01 声明排序的表执行 OPTIMIZE 后文件数不减少"
  - "reference: Trino 484 SortingFileWriter, SortBuffer, SortingFileWriterConfig"
related: [ADR-0235, ADR-0337]
code-anchors:
  - "novarocks/connector/iceberg/src/commit/data_writer/sorted_runs.rs (SortBuffer, SortedRun)"
  - "novarocks/connector/iceberg/src/commit/data_writer/streaming.rs (StreamingStagedDataFileWriter)"
---

## 问题

表声明了排序列时，写者收到的页先后不定。怎样让文件内部有序，又不让到达次序决定写出多少个文件？

## 裁决

1. **先攒后排。** 需要排序的写者按分区保留输入页。缓冲满或写入结束时，把一个分区的页一起排序，再按行组的写入批长取行写出。两个小文件无论谁先读到，都合成一个有序文件。
2. **同一写者共用一个缓冲。** 各分区合计达到 64 MiB 就写出占用最大的分区，直到低于上限。数值取自 Trino 484 的 `writer-sort-buffer-size` 默认值。
3. **逆序仍另开文件。** 同一分区下一次写出的首行若排在已写末行之前，先关闭原文件。接得上时继续写原文件。
4. **分区数按键计。** 一个分区的行在缓冲里、在文件里或两边都有，都只占一个名额，超出上限时照原错误拒绝。

## 影响

大于缓冲的乱序输入仍会写出多个文件，每个约对应一次写出的数据量。Trino 把满的缓冲写到临时文件，关闭时再归并，因此每个分区可以各有 64 MB。这里没有临时文件，若照样按分区计，百个分区的写者会占用数 GB，所以改为合计。乱序写入很多分区时，每个分区分到的缓冲较小，文件也较小。

页在缓冲期间仍计入原 Task 的内存。不要求排序的写者照旧收到即写。

## 何时重新评估

生产负载中排序表的文件明显小于目标大小时，增加临时文件和归并，并把缓冲改为按分区计。
