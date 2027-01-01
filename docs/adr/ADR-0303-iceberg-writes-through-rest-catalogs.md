---
id: ADR-0303
title: "Iceberg writes use REST catalog publication"
domain: [provider-spi, table-maintenance, frontend-dml]
status: active
supersedes: [ADR-0077, ADR-0196]
superseded-by: null
partially-supersedes:
  - id: ADR-0246
    scope: "Use standard REST requirements for file registration, including the initial name mapping."
    link: "ADR-0246-iceberg-add-files-uses-read-binding-and-atomic-registration.md"
  - id: ADR-0169
    scope: "Single-writer Hadoop catalog admission."
    link: "ADR-0169-read-only-hms-and-single-writer-admission.md"
  - id: ADR-0243
    scope: "Hadoop version and hint discovery roots."
    link: "ADR-0243-statement-authorized-iceberg-metadata-maintenance.md"
  - id: ADR-0118
    scope: "The Hadoop concrete client behind the provider-private catalog owner."
    link: "ADR-0118-iceberg-provider-private-catalog-owner.md"
  - id: ADR-0032
    scope: "Historical Hadoop CTAS compatibility guidance."
    link: "ADR-0032-frontend-ctas-staged-publication.md"
related: [ADR-0262, ADR-0292, ADR-0301, ADR-0302, ADR-0459]
date: 2026-12-05
provenance:
  - "discussion: 2026-12-05 Iceberg publication and Hadoop catalog retirement"
code-anchors:
  - "novarocks/connector/iceberg/src/catalog/glue/publication.rs (Publication::send_once)"
  - "novarocks/connector/iceberg/src/catalog/glue/drop.rs (Cleanup::run)"
  - "novarocks/connector/iceberg/src/catalog_config.rs (parse_catalog_configuration_with_binding_facts)"
  - "novarocks/connector/iceberg/src/catalog_control/add_files.rs (RegistrationPreparation::collect)"
  - "novarocks/server/process/src/deployment_config/catalog_declaration.rs (prepare_iceberg_catalog_file)"
---

## 问题

Iceberg 写入如何以同一目录发布合同服务生产和测试，并在多个写者使用同一仓库时保持可验证的提交与清理？

## 背景与执行事实

REST 服务拥有表名到当前元数据的指针。其提交协议核对表身份、分支及操作要求，再发布新指针。NovaRocks 的原语句与 Provider 保管冻结请求、提交证据及精确清理权。Hive Metastore 是只读兼容入口。

Hadoop catalog 曾使用固定版本文件及 hint 做发现，依赖存储服务安装固定键。该实现仅支持单写者的测试用途，测试由此走了一套与生产不同的发布协议。HDFS 存储和独立的 Spark 数据生产者各有自己的接口。

## 考虑过的选项

- 继续维护 Hadoop catalog 和各存储的固定槽条件创建。设计否决。单写者测试不会验证 REST 的提交要求、指针和未知结果，存储的原子创建能力也无法补齐这些目录语义。
- 所有 NovaRocks 写入交给 REST，测试经同一适配器，并用独占键写受管文件。采纳。

## 裁决

1. 角色配置的 Iceberg 定义使用 Trino 格式，并显式声明 `rest`、`glue` 或 `hive_metastore`。开发内存目录同样要求显式绑定 REST 或 HMS。配置错误在准备阶段返回。
2. REST 目录通过 REST 服务发布，HMS 的变更在副作用前拒绝。Native Glue 目录由 FE 使用 SDK 执行库创建和删除、普通空表创建及按名删除。目录和文件身份独立安装。普通空表先在独占位置生成初始清单列表和元数据，再用一次 CreateTable 发布指针。未确认效果时保留候选文件。Native Glue 的追加、ALTER 和 CTAS 遵循 [ADR-0459](ADR-0459-condition-native-glue-publication-on-table-versions.md)。
   按名删除没有版本条件。用户须避开同名并发修改。仅在 DeleteTable 明确成功后执行必要收尾，按原观察清理引用和适用的表目录。失答后即使查无此名也不重新删除或清理文件。文件清理失败保留已删除的目录效果。REST 删除请求显式要求服务端 purge。服务拒绝时不能改发注销、切换目录后端或在客户端清理文件。注销按原目录单独发送，不要求 purge。
3. 受管产物使用分配后的独占物理键、普通对象写与原操作清理。创建归属按准确对象和固定读回取证。本地私有文件安装保留 inode 边界。 [ADR-0301](ADR-0301-iceberg-managed-files-own-exclusive-object-keys.md)
4. Hadoop 固定版本文件与 hint 退出目录发现。维护继续核对当前表身份、准确元数据指针、日志与可达引用，并按原保留期逐批删除。
5. ADD FILES 允许同一批包含完整 ID 与整份无 ID 的 Parquet。每轮使用表 UUID、当前 Schema、默认分区规范和 main 条件。在表缺少映射时随追加安装，已有映射保持原文。标准 REST 条件无法阻止最后一次读取之后的单独属性修改。并发约定与读值风险见 [ADR-0246](ADR-0246-iceberg-add-files-uses-read-binding-and-atomic-registration.md)。

## 接受的妥协

已有 Hadoop 表需要先由可识别其历史发布方式的工具确认当前元数据，再纳入 REST 服务。Hadoop 专属的冻结请求与归属证据格式随实现退役。HDFS 仍按角色存储配置使用，Spark 测试生产者可继续产生受检的 READY 数据。

## 何时重新评估

新增目录写入协议时，先证明它能保留原操作的提交要求、未知结果归属、精确清理和生产等价的验证入口。
