---
id: ADR-0421
title: "Expire owned Iceberg snapshots after refresh"
domain: [frontend-mv, provider-spi, table-maintenance]
status: active
supersedes: []
superseded-by: null
date: 2026-12-27
provenance:
  - "discussion: 2026-12-27 post-publication snapshot expiration and cleanup"
code-anchors:
  - "novarocks/server/coordinator/src/query/mv_action/expiry.rs"
  - "novarocks/server/coordinator/src/mv/domain/iceberg_refresh/private_aggregate_refresh.rs"
  - "novarocks/connector/api/src/connector/metadata_maintenance.rs (ConnectorExpiryPurpose)"
  - "novarocks/connector/iceberg/src/catalog_control/metadata_maintenance.rs (execute_expire)"
  - "novarocks/connector/iceberg/src/catalog_control/staged_create.rs"
---

## 问题

一次刷新确证发布后，谁有权清理哪些物理表的历史，如何处理并发写入、历史缺失和部分失败？

## 背景与执行事实

公开物化视图 V 指向结果表 S。S 的发布记录 P 可以引用私有聚合状态表 T 的一个快照。只推进进度也能发布 P。T 可能没有新写入，也可能仍归 V 所有但已不参与这次发布。仅凭更新行数、表名或是否写过 T 都不能判断维护目标。

| 阶段 | 可用事实 | 责任 |
|---|---|---|
| 刷新准备 | 原目录代际、原表句柄、对象 UUID、P 指向的状态快照 | 从同一次完整 T 观察取得状态证明和读取绑定。每轮独立，不在两次加载间比较版本。 |
| 结果发布 | 本句确证的 P 和实际引用的 T | FE 选择 S 和可选 T，保留原语句身份和授权。 |
| 维护准备 | 按原对象身份另取的最新完整表历史 | Iceberg 在同一份元数据上核对 UUID、读取本表开关、判断是否有候选并准备首轮。 |
| 提交和回收 | 原操作的效果、核实结论、文件报告、执行体退出状态 | 每表独立记录。目录删除旧 metadata、快照过期和文件回收各有独立证据。 |

## 考虑过的选项

- **在原刷新中依次过期，采用。** 沿用 Trino 484 的语句开始时间、候选短路和按快照总数换算批量的做法。每次只推进一张表，复用语句控制和 Connector 提交路径，增加终页等待。
- **按名字重新查表并独立派发，设计否决。** 同名替换后可能拿到另一对象，原语句也不能控制迟到的删除。失去原调用的手动 EXECUTE 同样在变更前失败。
- **为自动维护保留每条历史证明并登记所有读者，成本否决。** 能减少缺证重算，却需要跨引擎共享读者和依赖信息。现有读者已经按可用证据判定能否复用。
- **跨表统一提交或精确删除指定数量，设计否决。** 两个物理表分别接受目录条件提交。标签、分支和并发写入都能改变实际数量，按固定数量截断会改变保留规则。

## 裁决

1. **只消费确证发布。** 延续 [ADR-0333](ADR-0333-verify-materialized-view-refreshes-within-the-statement.md) 和 [ADR-0407](ADR-0407-authorize-materialized-view-refreshes-as-the-caller.md)。只在 REFRESH 的数据或进度发布确证后启动，不重复检查手动过程权限。先 S，再处理 P 实际引用的 T。重新分区、无发布、失败、未决发布和 EXPLAIN 不触发。通过 V 的手动过程仍按 [ADR-0411](ADR-0411-maintain-owned-iceberg-storage-through-the-public-materialized-view.md) 授权并保护 S 的发布路径，普通表入口继续拒绝私有表。
2. **按表冻结意图。** 从原代际读取保留期和批量。默认 4 小时与 200，批量范围按 Trino 的非负 Java int。0 关闭全部维护访问。截止点为语句开始减保留期，早于纪元或无法表示就跳过。沿 [ADR-0057](ADR-0057-maintenance-fact-acquisition-split-by-provider-runtime-io.md) 由 Connector 解释表属性。先核 UUID，再看本表开关。首次关闭或没有严格早于截止点的快照时直接结束，不单独清理过龄引用。否则校验格式、位置提供者、GC，按首次全表快照数减批量、至少 1 换算保留数。遵守 Iceberg 分支、标签和当前头保护，不清理字典。重备按 [ADR-0321](ADR-0321-use-catalog-commit-conditions-for-iceberg-refs.md) 重新取证，复核身份和开关，保留原截止点与换算值。关停只影响观察到它的准备，不撤回已准备操作。
3. **一次交接一次核实。** 沿 [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 和 [ADR-0340](ADR-0340-query-failure-isolation-and-bounded-waits.md) 在实际提交和每批删除前核对原派发授权。确定冲突才按原预算重备。交接后未知且控制允许时，在原调用内核实一次。缺证不重发、不回收。仅删除引用可以提交，但不触发快照文件回收。确认移除快照后按 [ADR-0408](ADR-0408-reclaim-expired-iceberg-files-by-physical-reference.md) 审计可达性。
4. **业务结论与退出分开。** S 的拒绝、未知或回收不完整不阻止健康且仍获授权的 T。仅原调用可释放时才启动下一表。轮询或析构异常保留原件和首因，按原语句移交。访问实际退出后释放活动保护。普通维护失败不改变已确证的发布和行数。取消、超时和淘汰仍按原语句结算，累计已提交效果，冻结后的证据仅供诊断和收尾。
5. **日志轮转归目录。** S 新建时尊重显式键，缺省开启提交后清理并沿用 Iceberg 的日志上限。替换复用时逐键继承，内部重置保持原值。T 新建或实际替换布局时开启，保留自身上限。目录按提交清理挤出日志的旧 metadata 文件。FE 不补扫，固定路径读者遇到文件消失沿原错误失败。公开文档版本独立保留。

## 接受的妥协（诚实记录）

保留期过短会影响仍在读取旧文件的查询。自动过期不额外保护 MV 历史。失去 S 发布承载路径时按无适用发布处理。失去 P 到 T 头的等价证明时，依据 [当前绑定规则](ADR-0410-evaluate-materialized-view-freshness-and-aggregate-recovery-against-source-bindings.md) 独立判断 T，可信时可接续并完整覆盖 S，缺证时从源重算。依赖上游结果快照的嵌套读者可能报告过时或展开计算，即使上游行值相同。

两表没有共同回滚，单表提交成功后仍可能遗留文件。准备日志的拟移除数、回执计数、实际删除和目录轮转不能互相推断。取消后不会另建补删作业。

## 何时重新评估

- 若跨引擎可共享读者与版本依赖，或真实负载显示缺证重算和固定路径读取失败的代价不可接受，重新评估读者登记及额外保护。
- 若维护等待持续主导 REFRESH 终页耗时，依据逐表耗时、重试和回收数据重新评估批量与调度方式，并明确独立调度的授权和恢复责任。
- 若嵌套读者改用上游公开版本和展开后的叶子来证明新鲜度，重新核对缺证路径及对外说明。
