---
id: ADR-0468
title: "Publish Iceberg replacements against the original table"
domain: [provider-spi, frontend-dml]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0262
    scope: "Select the create transaction by intent and location, and validate append files against each attempt's schema. Preserve compact receiving and exact cleanup."
    link: "ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md"
related: [ADR-0461]
date: 2026-12-30
provenance:
  - "discussion: 2026-12-29 Iceberg table creation and atomic replacement with Trino 484 semantics"
code-anchors:
  - "novarocks/query/table-write/src/execution/ctas.rs (check_replacement_read)"
  - "novarocks/connector/iceberg/src/catalog_control/staged_create.rs (prepare_rest_staged_table_async)"
  - "novarocks/connector/iceberg/src/catalog_control/staged_create/replacement.rs (stage)"
  - "novarocks/connector/iceberg/src/catalog_control/staged_create/publication/definition.rs (publish_definition)"
  - "novarocks/connector/iceberg/src/commit/append_schema.rs"
---

## 问题

如何让同一条 SQL 既能读旧表又能完整替换它，同时区分首次建表时服务端已经产生的效果？

## 背景与执行事实

[Trino 484 的 REST 建表选择](https://github.com/trinodb/trino/blob/484/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/catalog/rest/TrinoRestCatalog.java#L452-L462)取决于新表在请求前是否有可用位置。已有表替换需要延续 UUID 和历史。[Iceberg 的替换规则](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/TableMetadata.java#L729-L757)允许新字段布局和无父快照。

## 考虑过的选项

先删再建会丢失表身份，并在两个操作之间暴露空档，因语义不符否决。只检查 UUID 会覆盖查询读取之后提交的行。每次元数据文件变化都拒绝提交又会让无关的属性编辑阻断普通写入。采用按原操作依赖提交的方式。

## 裁决

1. FE 保留创建、忽略已存在和替换三种意图。当前表自读使用 SQL 已绑定的读观察，按同一目录代次核对 UUID 和 main。已有目标的写入布局由 Connector 在原表上构造。新定义分配字段 ID、重绑分区和排序，并保留历史所需的名称映射与其他引用。
2. 新建有位置时暂存并按实际位置判空。缺表替换即使由服务选址仍暂存。两者的最终请求以 `assert-create` 保护同名竞争。普通创建没有位置时，服务先返回已创建的表和 UUID，再向同一张表追加。第一次创建和后续追加各有独立证据。暂存请求失败后不切换事务。
3. 已有表替换沿原位置，在同一提交内移除旧 main、应用定义并建立无父的新快照。请求核对原 UUID、main、字段分配、当前 Schema、分区和排序等实际依赖。定义建表、零行 CTAS 及 `WITH NO DATA` 都有空追加。文档管理的 MV 建表沿用 [ADR-0262](ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md) 的独立规则。
4. INSERT 和完整 ID 文件登记在每轮按实际字段身份、嵌套关系、类型和缺列默认值校验旧文件，在提交中固定本轮检查的 Schema 和默认分区规范。原文件可读才允许在新基线上重试。
5. 失答时核对候选 UUID、快照号和操作标记。后续写入改变 main 仍可从历史确认原候选。证据不足时保留未知。只回收能证明未发布且归原操作的对象，不删除同位置的其他文件，不撤销已生效的创建。

## 接受的妥协

服务端立即创建后，读者可能在装载结束前看到空表。装载失败也可能留下空表。替换产生新的快照根，旧增量窗口不能直接跨越两个根。历史过期可能使原请求永久无法归因。

## 何时重新评估

目录服务能够在不预先选址的情况下保证暂存创建，或支持持久查询原请求的最终结论时，重新评估可见性和失答核查。
