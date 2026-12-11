---
id: ADR-0316
title: "DROP uses the original catalog generation's registered objects"
domain: [catalog-attachment, connector-iceberg, materialized-view]
status: active
supersedes: [ADR-0116]
superseded-by: null
date: 2026-12-10
provenance:
  - "BLK-2 spec v4"
  - "Trino 484 DropSchemaTask and StandardErrorCode"
  - "Apache Iceberg 1.10.1 REST Catalog OpenAPI dropNamespace"
code-anchors:
  - "novarocks/server/coordinator/src/catalog_application/drop_action/restrict.rs"
  - "novarocks/connector/iceberg/src/catalog_control/views/async_listing.rs"
  - "novarocks/server/coordinator/src/query_execution/completion_facts/view_storage.rs"
  - "novarocks/catalog/service/src/service.rs"
---

## 裁决

DROP TABLE、DROP COLUMN 和开发模式的 DROP CATALOG 依据原目标、Provider 能力与目录生命周期执行。
MV 的 Ready 投影退出这些 DDL 的准入。私有存储仍由湖上的所有权和引用事实保护。点名读按原视图策略处理缺失来源，
REFRESH 核对当前定义和来源，改写只使用本语句证明合格的发布。

普通 DROP SCHEMA 在原 management Root 上固定 catalog generation 并准入删除。从目标 schema 的原始表名页和视图名页
探测第一个登记成员，包含已隐藏的私有 MV 存储。预检非空时返回 `SCHEMA_NOT_EMPTY`（34）并结束。
首个成员为私有存储时，错误给出 `system.metadata.materialized_views` 和
`system.runtime.materialized_view_storage_orphans` 两个排查入口。对象名留在 catalog 内。
CASCADE 继续完整发现和清理子对象。

## 并发与权限

依照 Trino 484 的尽力判空模型，其他写入者可以在预检结束后创建对象。两类清单均为空时，原语句至多派发一次
DropNamespace。Iceberg REST 该端点的明确 409 产生确定未提交与普通非空错误。Provider 的其他失败保留原分类。
原派发结果未知时，沿同一 operation 和原证据至多核对一次，只有可归属的已提交回执能收窄未知；
事后的 namespace 是否存在不能归因给原 DELETE。

NovaRocks 保留 HMS 只读能力的准入优先级。目标非空或 IF EXISTS 指向缺失目标时，同样先返回只读拒绝。
Trino 484 先判断目标是否存在及非空，再检查 DROP 权限。NovaRocks 的可写 REST catalog 继续采用自身的授权响应。

## 等待责任

普通 DDL 不再同步等待 MV readiness。开发文档过期 CALL 在原语句异步等待管理准入、有限干预和发布后安装，
继续保管原回执及实际退出。开发擦除仍由有限授权的原入口保管，直到 BLK-4 退役该状态族。
