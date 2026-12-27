---
id: ADR-0411
title: "Maintain owned Iceberg storage through the public materialized view"
domain: [frontend-mv, provider-spi, table-maintenance]
status: active
supersedes: []
superseded-by: null
date: 2026-12-26
provenance:
  - "discussion: approved MV2-12 specification and plan revision 2"
code-anchors:
  - "novarocks/server/coordinator/src/query/mv_maintenance_action.rs (Action, Sequence)"
  - "novarocks/server/coordinator/src/mv/domain/maintenance.rs (OwnedStorage)"
  - "novarocks/server/coordinator/src/mv/domain/staged_create/bind_created_view.rs (finish_creation_binding)"
  - "novarocks/connector/iceberg/src/commit/slot_change.rs (result_publication_path)"
  - "novarocks/connector/iceberg/src/catalog_control/metadata_maintenance.rs (reconcile_unknown)"
  - "novarocks/connector/iceberg/src/catalog_control/orphan_files.rs"
---

## 问题

同一物化视图有公开定义 V、结果表 S，有时还有私有聚合状态表 T。用户能对 V 执行维护时，怎样既不暴露私有表，又能确认每次实际整理或删除都作用于原对象？怎样让整理后的结果仍能解释其来源？

## 裁决

1. 用 `ALTER MATERIALIZED VIEW … EXECUTE` 公开数据整理、清单整理、快照过期和孤儿清理。执行者在 V 上需要表过程执行权限和空列集 SELECT。沿用 [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 的语句授权及逐批删除边界。维护不计算定义，因而不切换到所有者，也不要求读取基表。普通表入口保留对私有对象的保护。
2. 扩展 [ADR-0294](ADR-0294-iceberg-materialized-views-bind-public-definitions-to-private-storage.md) 的创建过程。原 CREATE 首先发布带初始绑定的 S，再由 REST 分配 V 的 UUID。V 保存原创建操作身份。V 回执丢失时，在原调用内核对操作、定义和存储指针。确认 V 后，对原 S 的 UUID、初始根、原元数据和空 main 作条件检查，仅写含 V UUID 的新绑定并切换根，不产生快照。失去该提交回执时重读原 S 的确切根。未能确认时保留已发布对象并报告失败。中断留下的单向指针不足以授权维护、首次刷新或同名接管。已有 V 的替换沿用原 UUID，无操作创建不补写。
3. FE 在原目录代际中按 V 的指针、S 的当前绑定和实际表对象、T 的正反向归属选择目标。全句固定这些身份，逐步重读，允许每张表独立推进快照。先 S 后 T，整理只选活跃状态，清理覆盖仍归属的状态。各表独立执行表级检查和条件提交。两次观察间存在外部并发窗口，不提供跨表原子性。
4. 复用 [ADR-0251](ADR-0251-iceberg-maintenance-commits-by-operation.md) 的各过程提交语义。清单整理保留当前管理根，同时保留历史发布引用的原绑定及依赖。手动过期按读者相同的边界遍历 S 的整理链，额外保护从头到承载发布或重置的快照。完整历史已确认承载位置消失时，残段按普通规则处理。T 按自身规则过期。后续刷新仍按 [ADR-0333](ADR-0333-verify-materialized-view-refreshes-within-the-statement.md) 判断状态等价和来源水位。快照过期后的文件回收遵循 [ADR-0408](ADR-0408-reclaim-expired-iceberg-files-by-physical-reference.md)。
5. CREATE、重置和位置属性变更检查已知写入冲突。孤儿清理前检查 V 的实际元数据位置、两表根、有效写入位置和全部保留引用。先看 T 是否引用 S 目录中的文件，再检查反向引用。按物理存储和目录分量比较，不依赖字符串前缀。历史文件不会随写入位置恢复默认而移动。无当前快照时仍做保护检查，跳过本表候选扫描。目录独占和足够长的保留期仍由运维保障。
6. 按 [ADR-0380](ADR-0380-keep-mutation-plans-in-the-statement-and-share-writer-preparation.md) 在原语句冻结参数和截止点，预留一次结果空间。每表一份独立操作，实际退出后再切换。收到未知结果时仅在原调用内依准确标记核实，缺证不重发。任一步失败即停，保留已确认的变更和原错误。过期后的物理回收不完整保留单独报告。按 [ADR-0340](ADR-0340-query-failure-isolation-and-bounded-waits.md) 将残余工作与活动许可一起交给原监督，未证实退出时保留责任。

## 后果

新建成功路径增加一次 S 的元数据提交。清理可能需要读取对端保留的全部清单。客户端只接收一次按指标汇总的结果或错误，内部按查询和操作记录每张表的观察与效果。若 S 已提交、T 未知，累计效果仍为已提交，T 的结果仍为未知。用户再次执行会重新选表和计算截止点，无法从上次失败位置续跑。
