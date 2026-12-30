---
id: ADR-0459
title: "Condition native Glue publication on table versions"
domain: [provider-spi, table-maintenance, frontend-dml]
status: active
supersedes: []
superseded-by: null
related: [ADR-0262, ADR-0303]
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 Native Glue publication and Trino 484 compatibility"
code-anchors:
  - "novarocks/connector/iceberg/src/catalog/glue/update.rs"
  - "novarocks/connector/iceberg/src/commit/publication_descriptor.rs"
  - "novarocks/connector/iceberg/src/catalog_control/staged_create/native.rs"
---

## 问题

Glue 用 VersionId 保护单表条件更新。失答后同一请求可能因上一次已成功而发生冲突。如何在保留原语句的计数、取消和清理权限时避免重复写入？

## 背景与执行事实

追加可以在原预算内重新准备。ALTER 即使不产生快照也要发布元数据。CTAS 首次可见时须包含全部文件。快照号无法单独证明这些操作的归属。

## 考虑过的选项

单独建锁需要让外部写者也遵守锁协议。按最新版本号重发旧投影会覆盖其他写者。采用 Trino 的同轮版本条件和 Iceberg 元数据历史核实，继续复用原发布记录。

## 裁决

- 冻结同一次 GetTable 的原指针、版本号、所有者和存储位置。投影来自最终重放的元数据。新文件只允许独占创建，发送授权在写完文件后取得。
- 传输重试保留原条件与候选。失答或冲突后绕过缓存。当前独占路径或同 UUID 的后继日志可证实发布。明确冲突还需同表历史能排除本次生效。无法确定时保留未知及可能可见的对象。
- CTAS 在原写集完整后以一次 CreateTable 发布含首次追加的第零版。核对独占文件或表 UUID，同名抢建不触发覆盖。
- 只在原发布记录首次确认后处理本轮退出历史的精确路径，删除失败记录警告。已拒绝的并发候选交孤儿回收，普通明确失败仅清理原操作独占且不可见的文件。

## 接受的妥协

历史被裁剪后可能长期无法确认。Glue 的版本归档与 Iceberg 的历史裁剪分别控制。更新会丢弃不属于投影的第三方 Glue 参数。

## 何时重新评估

目录协议提供可查询的幂等请求标识，或外部写者改变版本与历史语义时，重评核实方法。
