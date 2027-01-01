---
id: ADR-0491
title: "Project Hive partitions from the scan domain"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: 2026-12-31 Hive projected partitions"
  - "reference: Trino 484 PartitionProjection, PartitionProjectionProperties, DateProjection and InjectedProjection"
related: [ADR-0483, ADR-0486, ADR-0490]
code-anchors:
  - "novarocks/connector/hive/src/read/partition/projection.rs (Projection, Product)"
  - "novarocks/connector/hive/src/read/partition/projection/location.rs (Template)"
  - "novarocks/connector/hive/src/read/partition/selection.rs (Origin, Prepared)"
  - "tests/system-test-runner/src/scenarios/hive_partition_projection.rs (HivePartitionProjection)"
---

## 问题

表只登记了四个分区列和投影规则。一个租户有文件，另一个租户目录为空。规划如何取到两个分区，执行如何恢复相同的位置？

## 背景与执行事实

[Trino 484 的投影实现](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/projection/PartitionProjection.java) 同时接管取名和按名读取。日期键的名字保留 Hive 日期，目录中的日期可按其他格式表示。注入列只有在收到离散值集合后才有候选。

## 考虑过的选项

逐个发现目录会丢失无文件分区，并改变权限和限额的含义。先保留全部名称则让内存随各列候选数的乘积增长。

## 裁决

1. FE 按目录开关、表启用和忽略参数选择唯一来源。每个投影扫描保留同一时刻解析的 UTC 边界、列规则、位置模板和存储描述。压缩域驱动生成器。缺失或非离散的注入条件在取名时失败，按原始列属性错误传递。
2. 每个维度保留迭代位置，先检查空维度，再按键序逐个交付转义后的原名。完整预加载沿用精确域及剩余表达式。预加载溢出时从首项按原压缩域重放，保留 SQL 残余。重放不重新读取时钟。
3. 依原名还原键值和存储目录。仅默认布局或具有完整键序后缀且前缀无列引用的模板转义目录值。每个分区仍经过现有装载计数、角色本地存储绑定和文件列举，空目录也占一个分区名额。

## 接受的妥协（诚实记录）

重放可能再次遍历同一维度。日期格式在当前键类型范围内支持日历日期和 UTC 时间字段，不支持的格式直接拒绝。不会因组合数大而另加上限。

## 何时重新评估

新增分区键类型、元数据表、统计和动态过滤时，复核日期格式、离散域来源及重放范围。统计不得在丢失注入条件后重新发起无条件的分区选择。
