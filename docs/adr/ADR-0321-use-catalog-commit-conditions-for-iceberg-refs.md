---
id: ADR-0321
title: "Use catalog commit conditions for Iceberg refs and expiration"
domain: [table-maintenance, provider-spi, runtime-role]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0179
    scope: "Decision 6: local table coordination across catalog generations"
    link: "ADR-0179-iceberg-publication-lifecycle-and-evidence.md"
  - id: ADR-0317
    scope: "Decision 2: the Iceberg table coordination entries on the known leaf-work migration list"
    link: "ADR-0317-own-coordinator-executors-by-responsibility.md"
related: [ADR-0175, ADR-0243, ADR-0251]
date: 2026-12-11
provenance:
  - "Discussion: 2026-12-11 Iceberg table coordination and concurrent ref publication"
code-anchors:
  - "novarocks/connector/iceberg/src/catalog_control/catalog_mutation.rs (execute_existing_publication)"
  - "novarocks/connector/iceberg/src/commit/ref_action.rs (RefActionPlan::prepare)"
  - "novarocks/connector/iceberg/src/catalog_control/metadata_maintenance.rs (execute_expire)"
  - "novarocks/connector/iceberg/src/commit/snapshot_lifecycle_helpers/reclamation.rs (audit_predecessor)"
  - "novarocks/server/coordinator/src/mv/domain/ref_flow.rs (PreparedRefMutation::execute)"
---

## 问题

Iceberg 分支、标签与快照过期操作并发时，谁裁决提交，谁负责发现丢失的引用并保护文件？

## 背景与执行事实

Catalog 服务端原子检查 Iceberg 提交条件，再应用元数据更新。表 UUID 区分同名表对象的不同实例，ref 条件断言名称不存在或仍指向观察到的快照。每个 NovaRocks 请求通过所属 catalog generation 的会话授权和读取权威元数据。进程内表锁只能串行化使用同一个协调域的请求。其他进程、别名和晚到的外部提交都可以在读取与发布之间改变元数据。

Iceberg Java 的 `UpdateSnapshotReferencesOperation` 冻结事务基准，对过时基准的拒绝会终结 ref 更新。Spark 通过这一实现管理分支与标签。二者依赖 catalog 提交条件。Trino 484 的 Iceberg connector 沿用 SPI 对分支 DDL 的默认拒绝，其他表变更使用 Iceberg 的乐观提交。Java 在过期规划中刷新元数据，回收比较规划基准与提交后元数据。NovaRocks 还断言规划时见到的全部 ref，并审计实际提交前驱，因而能保护期间新增、随后随过期快照消失的 ref 所引用的文件。

## 考虑过的选项

- **保留进程内表锁（设计否决）。** 异步等待可以归还 FE 分派线程，同进程内也可避开部分 ref 竞争。锁的范围仍小于实际的提交域，也无法覆盖未知请求的迟到提交。表级并发裁决由能原子应用更新的 catalog 承担。
- **派发前额外重读（设计否决）。** 新读可以缩短看到旧状态的时间。该读与服务端提交之间仍有竞争窗口，每轮额外 I/O 无法给出提交保证。
- **以新基准自动重试普通 ref（设计否决）。** 重读能减少应用层收到的冲突，也会用新状态重新解释原命令。带 REPLACE 的请求可能覆盖另一条语句后来创建的 ref。

## 裁决

Native Glue 在同一次 GetTable 上计算过期集合并冻结 VersionId。只有本轮条件更新确认生效后才能消费该集合。后继提交可能先删除原元数据文件，回收时重读当前完整引用并核对 UUID、GC 和可达性即可。REST 保留前驱审计，包括压缩元数据和丢失引用保护。

1. **提交条件裁决 ref。** 普通分支、标签增删用请求内的权威快照，按观察到的表 UUID 和目标 ref 冻结条件，沿原 journal 派发一次。同名冲突类型化返回。FE 保留原 Provider 失败、证据和外部效果处置。准备阶段读到请求快照缺失时已知未提交，失败种类为 NotFound。派发后收到 HTTP 400 或 404 继续按 ADR-0175 保留可能已经发布的证据和 CommitUnknown。
2. **过期冲突按原 operation 重备。** 每一轮从权威元数据读取并核对计划内表 UUID，按固定时间和保留意图对本轮所见 ref 生成断言。明确的提交冲突可以在原预算内重读重算。确认 Applied 后按实际前驱审计丢失的 ref，在本轮回收保护其引用文件。
3. **清理诊断与提交结论各自保留。** 意外丢失的 ref 作为 cleanup 失败记录名称、快照 ID 和 manifest list。必要收尾成功时，expire SQL 成功，FE 写入清理警告。后续 orphan 清理按届时可达性与年龄独立判断。
4. **同步分派只承担本次 catalog I/O。** 退役 Iceberg 进程内表级协调及旧 MV staging ref 的内部受保护快进。公开快进继续由 SQL 准入拒绝。ADR-0317 的叶子作业规则继续适用。

## 接受的妥协（诚实记录）

两个并发请求均观察到同名 ref 缺失时，即使使用 IF NOT EXISTS，后提交者仍可能收到冲突。过期规划后新建的 ref 若指向本轮删除的旧快照，两条 SQL 都可能成功，而新 ref 随快照被 catalog 移除。清理警告保留运维核查线索，文件保留范围限于本轮回收。后续 orphan 清理可回收仍不可达且达到年龄条件的文件。

## 何时重新评估

若实际部署反复因 late ref 被 expire 移除而需要人工恢复，评估 catalog 能否在原子提交内表达保留所需的 ref 条件，并核对互操作性。若公开快进获得产品授权，按当时的 Iceberg 能力定义源与目标的提交条件。
