---
id: ADR-0497
title: "Bind Hive ROW paths against each Parquet file"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: 2026-12-31 Hive nested evolution and subfield projection"
  - "reference: Trino 484 HiveCoercionPolicy, ParquetTypeUtils and ParquetReader"
related: [ADR-0247, ADR-0485, ADR-0496]
code-anchors:
  - "novarocks/sql/planner/src/compiler/completion_driver/row_paths.rs (inputs)"
  - "novarocks/connector/hive/src/columns/nested.rs (HiveType)"
  - "novarocks/connector/hive/src/read/partition/mapping.rs (resolve)"
  - "novarocks/connector/hive/src/read/nested.rs (Binding)"
  - "novarocks/connector/hive/src/read/nested/levels.rs (Positions)"
  - "novarocks/storage/fs/src/physical_reader/parquet/representation.rs (leaf_batch_rows)"
  - "tests/system-test-runner/src/scenarios/hive_nested_projection.rs"
---

## 问题

只查 `customer.id` 时，能否跳过同一组内的城市？当一个分区只有编号、另一个分区还有城市时，`count(customer)` 应当如何处理缺失字段和父值？

## 背景与执行事实

[分区转换规则](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/util/HiveCoercionPolicy.java#L163-L179) 对共同位置逐个比较名称和类型。[物理字段构造](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/lib/trino-parquet/src/main/java/io/trino/parquet/ParquetTypeUtils.java#L319-L334) 在每个文件中按名查找子字段。当所有字段都没有匹配项时，[页源](https://github.com/trinodb/trino/blob/e2d50bb733e193607c44be84ad80ce2430ba1d01/plugin/trino-hive/src/main/java/io/trino/plugin/hive/parquet/ParquetPageSourceFactory.java#L520-L526) 返回空值。

## 考虑过的选项

读取整根会把未引用的宽字段带入每个批次。只看最终输出列会遗漏行过滤或掩码的输入。用子值是否非空推断父值会把存在但所有字段均为 NULL 的客户漏计。

## 裁决

1. 规划器按绑定列和 ROW 字段序号合并需求。父路径覆盖子路径，整列消费者或无法证明所有用途时读整根。列分配保留每个输出槽。Hive 把采用的路径冻结在表句柄，其他 Connector 可继续使用整列。
2. FE 递归检查所需根列的分区声明。STRUCT 只允许在末尾增删字段，ARRAY 元素和 MAP 两侧分别确定转换。BE 按每个文件重新匹配子字段，精确名称优先。顶层按位置的开关不影响子字段。
3. 读取整根时，至少有一个映射叶才能恢复父有效位，全部缺失则补类型化 NULL。窄投影仅补所需缺失路径，原行数保留。所有叶按同一批次读取。集合以重复层级分隔父位置，以定义层级区分 NULL、空集合、空元素。MAP 的键和值共用条目位置。INT96 仍按 ADR-0496 解码。
4. 原始物理叶同时决定列块范围、批大小估算和解码，选择行组时仍看文件的第一物理列块。下推验证以实际返回的对象字节区间和原列块做对照。

## 接受的妥协（诚实记录）

扫描仍交付完整的逻辑类型，未被消费的字段保留空槽。这样 SQL 表达式、字段序号和现有算子无需按文件改写。小文件探测和相邻区间合并可能使减少解码的收益大于减少请求字节的收益。

## 何时重新评估

加入新的投影消费者或按叶下推过滤时，须同时核对路径是否保留、物理类型是否可直接比较、父值和容器的空值规则是否仍然等价。
