---
id: ADR-0503
title: "Opt in to complete partition tuples for metadata aggregations"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-02
provenance:
  - "discussion: 2026-12-31 Hive discrete metadata queries"
  - "reference: Trino 484 MetadataQueryOptimizer, OptimizerConfig and HiveMetadata.getTableProperties"
related: [ADR-0425, ADR-0440, ADR-0490, ADR-0500]
code-anchors:
  - "novarocks/sql/planner/src/compiler/completion_driver/relations/metadata.rs (eligible, replace)"
  - "novarocks/sql/planner/src/compiler/completion_driver/relations/partitions.rs (Batch::partitions)"
  - "novarocks/connector/hive/src/read/partition/selection.rs (Prepared::discrete)"
  - "tests/system-test-runner/src/scenarios/hive_metadata_queries.rs (Checks::compare)"
---

## 问题

按日期分区的表里，今天有两行，明天的分区已经登记但还没有文件。读取数据时最大的日期是今天。如果直接聚合分区键则会得到明天。怎样让用户明确选择这项取舍，同时保留访问策略和 SQL 的其余求值？

## 裁决

`optimizer.optimize-metadata-queries` 提供默认值，初始关闭。会话属性 `optimize_metadata_queries` 可覆盖它。开启时，符合条件的 MIN、MAX、approx_distinct 和去重聚合可用每个分区的一组键值代替原扫描的行。只要同一聚合还有普通计数等需要行数的调用，就保留读取。排序、限制、确定性投影和过滤保持原有位置。显式采样或易变表达式阻止沿这条路径替换扫描。

FE 在访问检查之后沿逻辑计划标记候选。按扫描向原分区协商索取离散值，不依赖统计需求或静态谓词下推。Hive 在同一个已准备的读取句柄上按列绑定投影完整元组。多键保持组合和重复，SQL NULL 保留原类型。只装载了名称、需要数据列或有任一键没有单值时继续扫描。完整空集可以生成零行。HMS 错误和取消沿原路径传播。

列剪枝已经把扫描内谓词读取的列加入输出。编译器复用这些槽和类型构造 Values，只消除完整选择已精确满足且允许消除的条件。其余条件按原顺序过滤，外层的掩码、行策略、排序和聚合不变。最终仍须读取的扫描照常校验分区约束。整个过程无需查询文件是否存在，也不依赖分区元数据表或跨语句状态。

## 验证

`connector/hive-metadata-queries` 在三个 Worker 上对照普通与投影来源，检查分布式计划、结果和实际对象请求。补写第二天后，关闭静态下推仍应保留 SQL 的日期过滤。规则测试核对混合聚合、采样、易变投影和无数据时的输出。外部 Hive 套件另以 `hive_metadata_aggregates` 供显式双端对照。
