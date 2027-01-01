---
id: ADR-0485
title: "Assign Hive Parquet row groups before projection"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: 2026-12-31 Hive unpartitioned Parquet scans"
related: [ADR-0247, ADR-0292, ADR-0483, ADR-0484]
code-anchors:
  - "novarocks/connector/hive/src/read.rs (Table, Runtime)"
  - "novarocks/connector/hive/src/read/splits.rs (Source, File)"
  - "novarocks/connector/hive/src/read/pages.rs (Projection, Reader)"
  - "novarocks/storage/fs/src/physical_reader/parquet.rs (normalize_chunks, row_group_in_range)"
---

## 问题

一张外表的文件按 `note, amount` 存储。行组的两个列块落在相邻的读取范围。只查 `amount`、颠倒两列的次序或改为 `count(*)` 时，谁来读这个行组？如果写文件的程序把不存在的字典页偏移写为零，范围选择和实际读还会一致吗？

## 背景与执行事实

普通 Hive 目录没有提供每个文件的行组清单。HMS 的行数可以过时。协调器能从列表取得路径和大小，Worker 读 Footer 后才知道列块的位置。一个行组的读取可能跨过所分配的范围终点。

[Trino 484 的行组选择](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/lib/trino-parquet/src/main/java/io/trino/parquet/metadata/ParquetMetadata.java#L222-L227)取第一个物理列块。[起点计算](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/lib/trino-parquet/src/main/java/io/trino/parquet/metadata/ColumnChunkMetadata.java#L99-L110)仅接受正数且早于数据页的字典偏移。

## 考虑过的方案

1. 在 FE 打开所有 Footer 再派发行组。这样会把文件打开和解码工作提前到协调器。
2. 按投影后列块与范围是否重叠判定。跨界行组可能读取两次，零列查询也没有判据。
3. FE 只生成连续字节范围，BE 在投影前按原始文件确定归属。采用此项。

## 裁决

协调器沿本次目录绑定取文件位置，默认使用本机身份列举顶层。默认忽略隐藏、零字节和下层对象，递归与清单选择见 ADR-0492，保留原始对象键。按 [484 的范围分配](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/HiveSplitSource.java)，普通 Parquet 每段最多 120 MiB。最后两段均分余量，奇数字节给末段。Worker 对照本机目录代次和公开读取事实绑定文件，使用本机存储凭据。范围和投影中不传凭据。

在共享物理读者中按同一规则解释字典偏移，使范围选择和解码看到相同的列块。以相邻范围 `[0,100)` 和 `[100,200)` 为例，首数据页在 150，字典偏移为 80 时行组归左，偏移为 −1、0 或 100 时都归右。分配依据只用第一个物理列块。范围只决定归属，读者可取完整行组。无法解释的首列块和损坏的 Footer 按读取错误退出。

默认按名称将请求列映射到原始 Footer，也可按原始位置匹配。按文件顺序读取所需的叶，再恢复请求次序。条件所需的列保留到条件求值。零列投影从实际批次取得行数，内部计数列不参与文件匹配。空目录、未分到行组的合法范围与对象访问失败分别按实际结果上报。

## 接受的妥协（诚实记录）

同一文件的多个范围可能各读一次 Footer。普通目录的列举与读取之间没有表级快照，文件替换可能导致读取失败或观察到不同版本。标量类型演进、文件缺列和时间解释见 [ADR-0495](ADR-0495-read-hive-scalars-before-partition-coercion.md)。

## 何时重新评估

新增分区、嵌套投影、类型转换和页级裁剪时复核文件选择和数据映射。优化 Footer 复用时同时核对身份、文件版本与计量归属。
