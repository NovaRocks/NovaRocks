---
id: ADR-0408
title: "Reclaim expired Iceberg files by physical reference within the original statement"
domain: [provider-spi, table-maintenance]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0179
    scope: "Section 4's independent reclamation deadline and section 7's freshness window, per-file checks and Puffin association protection."
    link: "ADR-0179-iceberg-publication-lifecycle-and-evidence.md"
date: 2026-12-26
provenance:
  - "discussion: approved MV2-11 specification revision 4 and plan revision 6"
code-anchors:
  - "novarocks/connector/iceberg/src/catalog_control/metadata_maintenance.rs (execute_expire)"
  - "novarocks/connector/iceberg/src/commit/snapshot_lifecycle_helpers/reclamation.rs (reclaim)"
  - "novarocks/connector/iceberg/src/commit/snapshot_lifecycle_helpers/reclamation/reachability.rs (ReadJobs)"
  - "novarocks/connector/iceberg/src/read_snapshot/manifest_jobs.rs (run_each)"
  - "novarocks/connector/iceberg/src/access_binding/grouping.rs (group_by_access)"
  - "novarocks/connector/iceberg/src/catalog/object_deletion.rs (ObjectDeletion)"
---

## 问题

过期快照的元数据已经提交，哪些文件可以删除？谁负责读完清单、授权删除并处理失败？

一份数据文件 F 先后使用删除向量 P1、P2。若存活清单只引用 F 和 P2，继续保护 F 并不要求保留 P1。反过来，只要另一条有效删除向量还在 P1 中，就必须保留整个 P1。文件还可能在不同快照中分别作为数据、删除或统计使用，单看一类清单、分区规范或 URI 字面量会漏掉引用。

## 裁决

1. 沿用 [ADR-0179](ADR-0179-iceberg-publication-lifecycle-and-evidence.md) 的提交结论和保留策略。只有原发布已确认为 Applied 才进入回收。原语句重新读取一次完整元数据，核对表 UUID 和 `gc.enabled`，按 [ADR-0321](ADR-0321-use-catalog-commit-conditions-for-iceberg-refs.md) 检查实际引入标记的版本与前驱。当前全部快照（含游离历史）和意外丢失引用指向的快照共同受保护。丢失引用要报告，其他独占对象仍可回收。
2. 在同一绑定下按文件系统实际目标和路径判等，保留原 URI 做访问授权。同桶的 `s3` 与 `s3a` 可以指向同一对象。移除侧只从独占清单的 Added、Existing 条目和撤销的统计登记取候选。表统计有 Puffin 格式依据，分区统计可能是数据文件。按对象合并所有用途，优先采用内容、清单、清单列表、统计中的首类，类内选字典序最小的原 URI。
3. 先排除统计和清单等直接引用，再用存活删除清单核对所有内容及统计，最后用数据清单核对仍可能作为数据的对象。候选排空可停发。删除向量按所在物理文件判断，无须读 Puffin 页脚或逐个查询对象属性。
4. 沿用 [ADR-0400 的清单额度](ADR-0400-read-iceberg-manifests-in-parallel-per-catalog-generation.md)。与扫描取分片共用 `iceberg.split-manager-threads`。回收的单个步骤少于四份或配置为零时逐份读取。阻塞线程解码，原语句按完成次序接收和释放每份结果。额度限制同时在途和待交付的份数，停止补位后仍接收已启动的工作。完整文件观察继续按输入位置报告结果和失败。普通扫描按 [ADR-0406](ADR-0406-discover-iceberg-files-while-splits-are-consumed.md) 在取分片时读取清单。
5. 当前元数据、前驱或存活列表无法核实时整轮不删。移除侧文件已不存在可跳过，其他局部失败记录未处理数并继续核对独立候选。存活清单无法核实时保留内容，独占清单与列表仍可删。删除清单失败要保留待核统计。仅数据清单失败时，已排除其他引用且确认为 Puffin 的独立统计仍可删。
6. 按上述类别顺序，再按存储目标、凭据和授权范围分组，用原请求异步绑定整组。后端支持批量删除时按其能力切批，S3 一批至多 1000 个键。按 [ADR-0243](ADR-0243-statement-authorized-iceberg-metadata-maintenance.md) 和 [ADR-0340 第 3 节](ADR-0340-query-failure-isolation-and-bounded-waits.md) 的原语句边界，每次文件系统调用前单独授权，实际 HTTP 请求仍需准入。在原调用内登记结果后才可授权下一批。批调用出错时整批计失败，独立批继续。停止、到期或授权失效后不再派发，已经发出的调用等到实际退出。
7. 回收使用原语句的停止信号和可收短期限。提交重试预算只约束准备与重试。提交核实、收尾及其期限不变。清理失败不会改变已提交的结论，保留首因、阶段、批次和实际进度，未读清单内未知的文件数不作估算。

## 考虑过的选项

按快照增量推断删除集需要覆盖清单合并、游离历史、旧删除向量替换和跨用途复用。选择直接核对引用，代价是首次清理积压时要读更多清单。按物理地址去重，共享一份只读候选索引，逐份释放结果，避免保存全部存活内容。

在删除前周期性复核或逐个核对对象属性，仍会在最后一次检查和实际删除之间留下竞争窗口，还会因排队反复扫描。采用一次当前读取，并向调用方明确并发登记约束。

## 接受的妥协与重新评估

读取后另一写者仍可把同一对象登记回来。调用方须跨 FE 和外部写者错开旧对象登记与回收，删除结果未知时换用新地址。原语句停止后没有自动续删。批调用可能部分成功，后续处理要核实存储与当前引用。若实际清单读取成本成为瓶颈，或目录提供原子保护同一对象重新登记的能力，再评估增量计算或协调机制。
