---
id: ADR-0487
title: "Read Iceberg HMS pointers under the original request"
domain: [crate-boundary, provider-spi]
status: active
supersedes: [ADR-0216]
superseded-by: null
partially-supersedes:
  - id: ADR-0170
    scope: "The read-only HMS path uses a shared Thrift client. The legacy catalog dependency, framed option and Pilota assumptions no longer apply."
    link: "ADR-0170-third-party-crates-are-bounded-by-public-configuration-not-forked.md"
date: 2027-01-01
provenance:
  - "discussion: 2026-12-31 Hive and Iceberg catalog ownership"
  - "reference: Trino 484 AbstractMetastoreTableOperations and StaticTokenAwareMetastoreClientFactory"
related: [ADR-0169, ADR-0214, ADR-0481, ADR-0482]
code-anchors:
  - "novarocks/connector/iceberg/src/catalog/hive.rs (HiveCatalog, relation, location)"
  - "novarocks/connector/iceberg/src/catalog/pointer.rs (load, read_metadata)"
  - "novarocks/connector/iceberg/src/catalog_config.rs (prepare_hms_deployment_configuration)"
  - "novarocks/connector/hive-metastore/src/client.rs (Client)"
---

## 问题

外部写者更新退款表指针后，当前查询应读取新快照，按旧版本查询仍应读取旧行。如何使两次查询分别接受 HMS 及对象存储的访问控制，同时区分缺表与元数据损坏？

## 背景与执行事实

[ADR-0216](ADR-0216-hms-uses-upstream-catalog-with-read-fallbacks.md) 接受了上游 HMS 目录实现的三项限制。现在已有按实际地址准入的 [HMS 客户端](ADR-0481-bind-read-only-hive-metastore-calls-to-the-selected-catalog.md)，也有按请求访问 Iceberg 文件的绑定。Trino 484 先判断对象类型，再取 `metadata_location`。一个库同时出现普通表、视图与 Iceberg 表是合法的。

## 考虑过的方案

缺表后再发一个存在性检查，无法还原第一次查询的事实，访问被拒绝时还会多发请求。保留两个实现同时读取会让身份选择、文件授权和错误归类取决于调用入口。采用统一的 HMS 协议实现，各目录独立决定如何解释返回的记录。

## 裁决

- 每个 Iceberg HMS 协调器安装独立的地址顺序、固定用户名、TLS 设置和重试状态。每次建连先完成本目录要求的身份初始化。规划列出可能使用的依赖，每次实际发送沿原请求准入所选服务。
- 名称清单保留混合库条目。只需名称时使用摘要，明确要求 Iceberg 表清单时调用 `get_table_names_by_filter`，由 HMS 按 `table_type` 筛选大写和小写两种写法。具名目录使用本安装的库名编码。列发现仍经原有逐表授权。表不存在、其他表型、缺少指针和服务失败分别返回各自的原因。
- 每次表观察读取当时的指针。Iceberg 通过原请求的文件访问绑定打开元数据，再解释历史版本、清单及删除文件。Glue 与 HMS 共用指针物化，Glue 独有的版本与更新基线仍由 Glue 提供。完整 JSON 采用 [ADR-0214](ADR-0214-iceberg-schema-depth-by-decoder-owner.md) 的解码入口。
- 已有指针指向不存在的元数据文件时，该表的元数据无效。对象存储的拒绝、截止和取消保留原请求的错误。不得再发一次查表覆盖原因。HMS 继续遵循 [ADR-0169](ADR-0169-read-only-hms-and-single-writer-admission.md) 的只读边界。

## 接受的妥协（诚实记录）

原生表清单按 Trino 484 的两种参数拼写列举，只按表名访问时仍以不区分大小写的格式标记为准。名称与详情可能在两次观察之间发生变化，目录列表不提供跨表快照。依赖已删除文件的时间旅行仍可能失败。

## 何时重新评估

需要支持其他写入方的参数拼写，或目录引入跨语句可变缓存时，复核清单请求和当前指针的可见窗口。
