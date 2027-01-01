---
id: ADR-0495
title: "Read Hive scalars before partition coercion"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: 2026-12-31 Hive scalar evolution and timestamp precision"
  - "reference: Trino 484 HiveSplitManager, HiveCoercionPolicy, ParquetPageSourceFactory and ColumnReaderFactory"
related: [ADR-0485, ADR-0486, ADR-0494]
code-anchors:
  - "novarocks/connector/hive/src/read/partition/mapping.rs (sources)"
  - "novarocks/storage/fs/src/physical_reader/parquet/leaves.rs (ParquetLeafReader::next_batch)"
  - "novarocks/connector/hive/src/read/pages.rs (Projection::bind)"
  - "novarocks/connector/hive/src/read/scalar.rs (Leaf::array)"
  - "novarocks/connector/hive/src/read/temporal.rs (int96, int64)"
  - "tests/system-test-runner/src/scenarios/hive_temporal_files.rs"
---

## 问题

旧分区记载两位小数，文件保留三位，表现在只保留一位。文件中的 1.249 应交付多少？同一行的 INT96 时间在 2500 年，如何保留到纳秒精度？

## 背景与执行事实

[Trino 484 分区绑定](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/HiveSplitManager.java#L465-L537) 决定分区列到表列的转换。[Parquet 页源](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/parquet/ParquetPageSourceFactory.java#L504-L582) 还要根据实际文件选择读取类型。parquet 60.2.0 的 Arrow 读者默认把 INT96 转成 i64 纪元纳秒，2500 年超出这个范围。[Trino 解码](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/lib/trino-parquet/src/main/java/io/trino/parquet/ParquetTimestampUtils.java#L62-L66) 保留了秒内纳秒。

## 考虑过的选项

直接按当前表类型读会把样例舍入成 1.2。先把时间改成微秒会丢掉最后三位。为 INT96 单独再读一次文件会重复 I/O，还得在行组筛选和空值变化后重新对齐相邻列。

## 裁决

1. FE 保留每个必要列的原始位置，对输出、过滤和策略需要的列检查分区转换。仅把与表不同的源类型带到 Split。分区记录缺列时仍按表类型查找文件。必要列的类型不兼容时报告 `HIVE_PARTITION_SCHEMA_MISMATCH`。
2. BE 按目录或会话选择名称或顶层位置。按名时先精确匹配，再忽略大小写。只有缺失的文件列才按目标类型补整列 NULL。物理类型、逻辑注解和读取类型共同决定解码方式。之后才按分区类型向表类型转换。样例先得到 1.25，再得到 1.3。值转换能否返回 NULL 取决于具体来源和目标。
3. 共享文件读者按同一份行组选择和批次行数交付所需叶的原始值、定义层级、重复层级和起始行号，沿用原有范围读取、取消与计量。Hive 解码 INT96 的儒略日和日内纳秒，按原时间取时区偏移，再舍入到目标精度。INT64 遵循注解的单位和 UTC 调整标记。分区时间键单独按毫秒解释。
4. 目录默认采用各节点本地时区。部署时建议给各角色显式配置同一个 `hive.parquet.time-zone`。会话可切换列匹配方式和时间精度，见[读取演进前的 Parquet 文件](../guides/zh/user-guide/configuration/catalogs.md#读取演进前的-parquet-文件)。

## 接受的妥协（诚实记录）

Hive 为保留原值与层级，承担按叶构造输出数组的成本。其他使用 Arrow 解码的读者继续采用原来的批读取入口。按位置读取会受文件列重排影响。不同节点的本地时区可能不同。

## 何时重新评估

加入嵌套类型和页级裁剪时复核父子层级、行位置与舍入后的值域。只有能同时保留全部必要信息的上游批读接口才适合替换现有解码。
