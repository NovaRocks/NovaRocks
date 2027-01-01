---
id: ADR-0486
title: "Load Hive partitions by original name"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: 2026-12-31 Hive partition identity and location"
related: [ADR-0481, ADR-0483, ADR-0484, ADR-0485]
code-anchors:
  - "novarocks/connector/hive/src/read/partition.rs (Plan, Selected)"
  - "novarocks/connector/hive/src/read/partition/value.rs (KeyType, Constant)"
  - "novarocks/connector/hive/src/read/splits.rs (files, Source)"
  - "novarocks/connector/hive/src/read/pages.rs (Projection)"
  - "novarocks/connector/hive-metastore/src/client.rs (partition_names, partitions_by_names)"
---

## 问题

订单表旧分区是 ORC，新分区的 Parquet 文件在另一个桶中。按新日期查询时，怎样既避开旧数据又正确输出文件中没有的日期？如果两个分区名分别为 `p=007` 和 `p=7`，查询整数 `p=7` 应取哪个目录？

## 背景与执行事实

HMS 列出分区名，批量询问时接受这些原名并按分区返回原值、位置和存储格式。两个名字可以有相同的 SQL 值，但位置不同。分区的实际位置也可以不含任何键名。

[Trino 484 的候选解析](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/HivePartitionManager.java#L285-L299)按键序取类型值，同时保留原分区名。[装载选中分区](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/HiveSplitManager.java#L336-L405)时才检查分区的可读性和列定义。空整数字符串在[候选解析](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/util/HiveUtil.java#L298-L305)中可作为零，作为[实际行值](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/util/HiveUtil.java#L622-L636)则会解析失败。

## 考虑过的方案

1. 用格式化的常量构造目录或详情请求。这样会把整数键的两份数据合为一份，也会失去外部位置。
2. 提前校验全表所有分区的格式。这样窄查会因未选中的旧分区失败。
3. 仅以候选值筛选，使用原名装载详情，按详情里的值和位置读文件。采用此项。

## 裁决

绑定普通表时检查表种类、在线状态与键定义。开始请求 Split 时检查表的 `object_not_readable`。协调器列举分区名，先按分隔符拆段，再按 Hive 规则解转义。分区范围的选择、表达式预筛、残余和限额见 [ADR-0490](ADR-0490-select-hive-partitions-for-each-logical-scan.md)。每个原名都参与选择，即使常量相同。采用 484 的默认详情批次，从 10 起步，翻倍至 100。

只对入选分区检查离线标记、读取限制、存储格式与列定义。入选详情缺失按分区在查询期间消失报错。使用该分区的完整位置，包括空路径段。只列举当前目录并沿用原文件选择和行组规则。原名和位置随范围传递，分区键只附带本次所需的原值。Worker 以原值生成列，输出行数取实际物理批次。即使只查询分区键，仍按文件行组读取基数。已经派发的文件消失会使查询失败。

## 接受的妥协（诚实记录）

本项取全部候选名，在协调器执行可用的等值筛选。保留名称列表有内存成本，但不会假定存储采用规范化字符串。普通对象前缀可能为空，列举与读取之间也没有快照。分区筛选见 ADR-0490。标量分区键、时间精度和文件列演进见 [ADR-0496](ADR-0496-read-hive-scalars-before-partition-coercion.md)。

## 何时重新评估

扩展条件下推、分区投影、分桶和元数据缓存时继续区分原始分区身份、SQL 值、真实位置和观察时机。目录迁移后的新观察不能复用旧的文件位置。
