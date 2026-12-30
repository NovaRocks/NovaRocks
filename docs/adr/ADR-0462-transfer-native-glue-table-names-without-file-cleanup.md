---
id: ADR-0462
title: "Transfer native Glue table names without file cleanup"
domain: [provider-spi, table-maintenance, frontend-dml]
status: active
supersedes: []
superseded-by: null
related: [ADR-0118, ADR-0303, ADR-0459]
date: 2026-12-30
provenance:
  - "discussion: 2026-12-29 Native Glue table handoff and Trino 484 compatibility"
code-anchors:
  - "novarocks/connector/iceberg/src/catalog/glue/handoff.rs"
  - "novarocks/connector/iceberg/src/catalog/glue/rename.rs"
  - "novarocks/connector/iceberg/src/catalog_control/registration.rs"
  - "novarocks/connector/iceberg/src/catalog_control/catalog_mutation/handoff.rs"
---

## 问题

两个名字可能引用同一份 Iceberg 元数据。如何处理注册、注销和改名中的失败，同时保留文件、历史、原始报错和实际发生的目录变更？

## 背景与执行事实

Glue 创建成功只确认本次创建，不返回目标版本。删除只按名执行。另一方也能用同一 UUID 和文件登记目标。[条件更新](ADR-0459-condition-native-glue-publication-on-table-versions.md)保护单名提交，无法保护双名切换。

## 考虑过的选项

额外分布式锁需所有外部写者配合。重用建空表后的失答认领会把别人的同指针登记算作成功。重用普通删表可能删除仍在使用的文件。沿用 Trino 和 Apache Iceberg 的非原子改名，并把每一步交给已有的发布日志。

## 裁决

查询层按当前用户核对过程执行权及建表、删除或改名权。[Connector](ADR-0118-iceberg-provider-private-catalog-owner.md) 在同一目录代次执行操作。[REST 的提交路径](ADR-0303-iceberg-writes-through-rest-catalogs.md)不接管 Native 请求。

- 注册按显式文件或目录中唯一最高版本读已有元数据。注销只删除目录条目。两者都不取得原始文件的清理权。
- 改名先创建目标，收到明确成功才移除源名。每一步沿原语句分别申请发送授权，记录独立的日志条目，首次成功立即交回已生效事实。后一动作失败时保留前一动作的事实和后续诊断。
- 源名确定未移除时重新读取两侧。原版本、两侧投影和同一文件中的表身份均吻合才尝试按名移除目标一次。移除源名结果不明时保留目标，补偿结果不明时停止删除。回读只提供诊断，不产生成功证明。
- 目录变更后清除对应名字的快照与物理表缓存。Glue 列表逐次请求服务。已绑定的读者继续使用原文件。

## 接受的妥协

两个名字短期内可以同时可见。读后替换和同内容重建无法可靠识别。操作者要暂停两侧写入、DDL 和清理，等旧清理实际结束，保存最后一次确认的指针，核对交接结果后才恢复单一写者及其清理权限。详见[运维步骤](../guides/zh/user-guide/connectors/iceberg/lifecycle.md#交接-glue-基表)。

## 何时重新评估

Glue 提供原子改名、带版本条件的删除或可查询的幂等创建凭据时，重新评估补偿和归属判断。
