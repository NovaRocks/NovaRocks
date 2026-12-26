---
id: ADR-0343
title: "Keep catalog publication local and recover materialized views from Iceberg"
domain: [catalog-attachment, frontend-state-families, frontend-durable-records, crate-boundary, provider-spi]
status: active
supersedes: [ADR-0114, ADR-0122, ADR-0143]
superseded-by: null
partially-superseded-by: [ADR-0410]
partially-superseded-scope:
  ADR-0410: "Development catalogs publish after materialization under rule 2."
partially-supersedes:
  - id: ADR-0140
    scope: "Retire the StateStore contract and conformance crates. General provider and test isolation still apply."
    link: "ADR-0140-state-store-contract-and-testkit-crates.md"
  - id: ADR-0217
    scope: "Retire only the MySQL storage provider, driver and dedicated fixtures in rule 1. Keep Trino as the sole SQL entry."
    link: "ADR-0217-sole-trino-entry-and-application-owned-completion.md"
  - id: ADR-0292
    scope: "Remove the remaining StateStore family references in rule 6 and the upgrade discussion. Preserve role-local deployment and generation ownership."
    link: "ADR-0292-install-catalogs-and-credentials-per-native-role.md"
  - id: ADR-0338
    scope: "Retire the generic storage contract and implementations retained by rule 5. Preserve lake verification and rejection of retired keys."
    link: "ADR-0338-verify-mv-rewrites-against-the-lake-without-frontend-storage.md"
date: 2026-12-17
provenance:
  - "discussion: 2026-12-17 Catalog publication and retirement of generic frontend storage"
  - "PR: https://github.com/NovaRocks/NovaRocks/pull/1488"
code-anchors:
  - "novarocks/catalog/service/src/service/development.rs (create_development_catalog, drop_development_catalog)"
  - "novarocks/catalog/service/src/desired_state/dev_memory.rs (DevMemoryCatalogSource)"
  - "novarocks/connector/iceberg/src/role_binding.rs (materialize_control_blocking)"
---

## 问题

目录定义、实例和物化视图分别由谁保存，FE 重启后需要从哪里恢复哪些事实？

## 背景与执行事实

| 事实 | 来源与寿命 |
|---|---|
| 生产目录与凭据 | FE 和 BE 从各自的角色文件装载。每个角色用本地凭据建立实例。 |
| 开发动态目录 | `DevMemoryCatalogSource` 为本进程准备候选定义，已发布记录由控制代当前表保存。删除后重建同名目录会得到新的来源身份和版本。 |
| 配置与代际 | 同一来源条目可以换配置。`source_entry_id` 只识别来源，读取还要持有准确版本的绑定。 |
| 物化视图 | Iceberg 保存公开定义、私有表和已发布结果。FE 在使用时回湖核验，重启后从空的改写索引开始。 |

按 [ADR-0410](ADR-0410-publish-development-catalogs-after-materialization.md)，`create_development_catalog` 在本地物化成功后才发布完整实例，确认物化失败时可改正并同名重发。
`drop_development_catalog` 删除取得 DDL 锁时该名字指向的代次。已经完成绑定的读取继续使用原代。
两个操作都不需要通用数据库提供提交历史。

## 考虑过的选项

- **保留独立存储包或可选 SQLite 实现（成本否决）。** 将来有磁盘缓存需求时或许能复用部分实现。当前没有生产消费者，却要持续维护事务、版本、尝试核实、后端服务和一致性测试。
- **用持久登记恢复开发目录（设计否决）。** 跨重启保留定义会改变开发目录的寿命，也不能替代各角色本地的凭据和配置核对。
- **按实际来源重建（采用）。** 目录和湖上对象可以独立恢复。目录变更只需在原语句内记录实际生效点。

## 裁决

1. **按来源恢复。** 移除通用 StateStore API、运行时、测试库和 SQLite、MySQL、FoundationDB 后端。角色继续拒绝旧配置键，不探测、迁移或删除旧库。旧数据由原持有人保管。
2. **按生效点报告。** 开发目录先发布定义再装载的约定由 [ADR-0410](ADR-0410-publish-development-catalogs-after-materialization.md) 取代。目录服务在切换控制代前取得原语句授权，切换后立即报告实际效果，再释放 DDL 锁并通知新建或释放旧代。未提交标记不能证明执行退出。湖上提交由原 Connector 核实。
3. **按原定义绑定。** 工厂核对 Provider 和实例归属，角色继续使用原类型化属性。不得从运行时默认值或请求中的干扰属性重建定义。
4. **按服务验证寿命。** 取消 FE 状态族清单、持久前缀登记和扫描。统计缓存验证来源修订，本地视图验证新进程不可见，DML 验证发布与收尾，BE 拓扑验证到期与换代。原 ADR-0114 在此指 `ADR-0114-closed-frontend-state-family-manifest.md`。

## 接受的妥协（诚实记录）

开发目录在 FE 重启后需要重新创建。再次指向同一仓库可读取原湖上对象。未来若需持久状态，须按其数据模型重新选型。
移除 MySQL 服务及唯一借用其镜像的客户端拒绝场景后，不再单独观察 MySQL 握手首包。Trino HTTP 保留正向互操作验证，Iceberg REST 夹具仍可独立使用 JDBC SQLite。

## 何时重新评估

- 产品要求动态目录跨 FE 重启恢复，或新增需要协调写入的共享状态时，先明确权威来源、并发与恢复语义。
- 测量表明元数据重读成为瓶颈，且本地磁盘复用有收益时，按缓存失效、容量和重建成本比较存储方案。
- 出现明确的协议误接入风险或独立部署验收要求时，重新评估专门的负向协议测试。
