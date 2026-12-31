---
id: ADR-0474
title: "Restore Iceberg main and remove statistics by snapshot"
domain: [provider-spi, table-maintenance]
status: active
supersedes: []
superseded-by: null
date: 2026-12-31
provenance:
  - "discussion: 2026-12-31 Iceberg snapshot recovery and statistics removal"
related: [ADR-0243, ADR-0251, ADR-0472]
code-anchors:
  - "novarocks/query/statements/src/sql/catalog_call.rs (RollbackCall)"
  - "novarocks/query/statements/src/service/statement_session/trino_statement.rs (execute_rollback_call)"
  - "novarocks/connector/iceberg/src/catalog_control/metadata_maintenance.rs (execute_metadata_update)"
  - "novarocks/connector/iceberg/src/catalog_control/metadata_maintenance/recovery.rs (rollback, drop_statistics)"
  - "novarocks/maintenance/tables/src/execution/iceberg.rs (run_trino_metadata_procedure)"
---

## 问题

替表后 main 从根 A 切到根 B。管理员要求重新读取 A 的数据，当前列定义和标签仍需保留。另一个常见操作是撤下历史快照的扩展统计。两者都只改表元数据，但需要目录比较的事实、对外结果和并发影响有何区别？

## 裁决

1. 表过程沿现有目标表授权。兼容目录 CALL 在自己的过程权限下求值并解析目标，使用原身份检查策略。两者以同一条语句的维护执行者操作原表，保留各自的命令完成或指标结果。当前只对可写 REST 基表开放。解析后的 UUID 与准备和提交各轮观察一致，排除物化视图存储。
2. 每轮观察完整快照集合，允许切换到保留的其他根。目标已是当前快照时成功且不发布。否则仅提交 main 的 SetSnapshotRef，附同轮表 UUID 和 main 快照号要求，保留该轮观察到的引用策略。后续读取仍区分当前定义与指定版本定义。其他引用、序列号、分区定义和统计不随之倒退。
3. 移除扩展统计时按同轮列举的表统计逐快照生成 RemoveStatistics，使用仅元数据请求。只比较表 UUID。没有文件时返回零。成功回执携带该轮列举数，不累计冲突重试轮，分区统计与 Puffin 物理文件不由此过程删除。
4. 确定冲突后按原策略重新准备。结果未知时沿用[原操作的归属核对](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md)，当前指向和统计是否存在都不足以确认本次提交。保留设置和旧文件清理由各目录按其原有职责处理。

## 影响

同一快照号上的保留策略修改无法由引用要求检测，晚提交的切换可覆盖同时修改的策略。统计移除按快照号生效，也可能解除同时更新的统计。与其他引擎协作时错开操作并复查结果。整表版本互斥会使无关写入产生冲突，进程内锁也无法覆盖外部写者。

## 依据

- [Trino 484 表过程的统计事务和快照切换](https://github.com/trinodb/trino/blob/484/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/IcebergMetadata.java#L2412-L2440)
- [Trino 484 目录过程的参数、身份与目标](https://github.com/trinodb/trino/blob/484/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/procedure/RollbackToSnapshotProcedure.java)
