---
id: ADR-0333
title: "Verify materialized view refreshes within the statement and publish conditionally"
domain: [frontend-mv]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0422
    scope: "Rule 2. Forced refresh and independently usable state precede the unchanged-result decision. Keep statement-local verification."
    link: "ADR-0422-choose-materialized-view-refreshes-from-current-inputs.md"
partially-supersedes:
  - id: ADR-0278
    scope: "Cross-statement replay, durable verification and retirement, and the dedicated execution budget. Visible tuples, input consumption and actual withdrawal checks remain in force. Source delivery follows ADR-0271 rule 5."
    link: "ADR-0278-mv-maintains-visible-tuples-and-replays-verification.md"
  - id: ADR-0282
    scope: "Pending-based recovery and exclusive coordination. Named lake observations, original request evidence and conditional commits remain in force."
    link: "ADR-0282-materialized-view-mutations-use-lake-evidence.md"
  - id: ADR-0290
    scope: "Leading-window deltas, prefix verification and explicit rebuild. Private layouts and state-before-result publication remain in force."
    link: "ADR-0290-aggregate-mv-state-precedes-result-publication.md"
date: 2026-12-15
provenance:
  - "discussion: 2026-12-14 Aggregate result replacement, concurrent refresh and ordered readback"
code-anchors:
  - "novarocks/maintenance/mv/src/aggregate_refresh.rs (effects)"
  - "novarocks/maintenance/mv/src/persistence/resolution.rs (resolve_refresh_state)"
  - "novarocks/server/coordinator/src/mv/domain/refresh/decision.rs (verify_refresh)"
  - "novarocks/server/coordinator/src/query/mv_action/step/source.rs (verify_original_publication)"
  - "novarocks/connector/iceberg/src/commit/write_stack/control.rs (validate_publication_base)"
---

## 问题

多条语句可以同时刷新同一个物化视图时，哪些事实足以发布结果，下一条语句如何接续部分成功的刷新？

## 背景与执行事实

外部调度器向任意 FE 提交点名刷新。一个公开视图 V 指向私有结果表 S，聚合视图另有一张私有状态表 T。Iceberg 对一张表提供条件提交。写 T、写 S、向客户端回报以及更新 FE 本地投影是四件可以分别失败的事。

| 事实 | 谁能给出 | 能决定什么 |
|---|---|---|
| 当前 V、S 的 UUID 和根绑定 B | 按名取得的湖上观察 | 本句可以操作哪个对象和哪一代定义 |
| 同一快照的私有发布记录 P 和标准刷新记录 | S 的快照及 P 引用的历史绑定 | 可服务的结果、源端点与所用 T 快照 |
| 实际 T 头、布局、状态记录和物理整理证据 | T 的独立观察 | 是否可以复用 T，以及本次差量读取的物理起点 |
| 实际输入消费、撤回请求和匹配份数 | 原语句内参与执行的 Worker | 相应写入能否派发 |
| 原请求的确定回执或准确核实结果 | 提交该请求的 Provider | 该语句的外部效果、计数及可清理文件 |
| 最新投影 | FE 写后重读 | 下次查找的候选，本身不授予读取资格 |

例如 P 指向 T5，整理后 T6 与 T5 等价。下一句从 P 记录的源端点维护 T6。若写出 T7，则从 T6 到 T7 生成结果变化，按 T6 的实际文件位置撤回。若 T7 已经提交而 S 写入失败，下一句读到的 T7 领先于 S。此时仅凭旧 P 无法证明从 S 撤回某个历史前段再应用新变化的结果正确。

## 考虑过的选项

- 持久化待核验窗口并要求下句重放，能保留上次采用的计算路径。每次刷新将增加独立的标记写入，跨版本还要解释旧规划预算与中断位置。当前产品允许从完整状态重做，按成本否决。
- 按名字在单个 FE 串行所有操作，能减少进程内冲突。另一 FE 和外部维护不受这个队列约束，无法由队列证明发布条件，按设计否决。
- 从每次实际观察重新规划，按表核验并条件发布。Trino 484 对已新鲜结果直接返回零，需要工作时才按开关选择增量或完整重算。采用这个顺序。聚合私有状态和实际撤回核验由本引擎另行负责。状态布局可增量维护，按实际份数核验能阻止漏写后继续少删或多删造成错误结果，代价是读取待撤回内容并归并执行汇总。

## 裁决

1. **先判定发布资格。** 按 [ADR-0305](ADR-0305-iceberg-mv-publication-and-query-freshness.md) 解释发布对。只沿有等价证据的物理整理回看，重置结束旧代际。两侧合法缺失与单侧损坏分开。损坏时点名读取、解释和刷新报错并给出删除重建指引，透明改写跳过。合法过期只影响需要那段历史的计算。保留 ADR-0326 的逐位置源端点计数。
2. **当句验证实际维护。** 普通刷新已新鲜就返回零。否则关闭增量时从源完整重算。规划估算只参与选型，执行使用普通会话资源限额。沿 [ADR-0278](ADR-0278-mv-maintains-visible-tuples-and-replays-verification.md) 第 3 条执行输入消费与完成条件。需要撤回时由 `verify_refresh` 检查同一次计算的撤回汇总，份数不足、汇总缺失或矛盾就停止对应发布。保留实际请求、匹配与不足键计数。核验失败不会创建跨语句义务。
3. **先确认 T，再决定 S。** `AggregateRefreshBaseline::effects` 只允许对齐的状态使用本次实际 T 头做差量起点。净零变化可仅推进 P。T 领先、缺少适用 P 或对齐证据不足时，独立检查 T 的归属、布局、端点和所需窗口，可直接复用、继续维护或从源重算。随后从确证的 T 完整覆盖 S。缺失或异主的必需 T 不能自动接管。任何一笔已提交的 S 都只声明它实际消费的端点。
4. **按对象和提交方式竞争。** 同 FE 与跨 FE 都以湖上条件裁决。T、S 增量、仅进度、分区替换和重分区使用固定基准。同一对象的固定头推进在写会话准入、派发前和条件提交时都归为确定冲突。非法请求、身份变化和未知结果保持各自分类。普通 S 全量覆盖可按原预算换父，逐轮重查原根绑定。一次覆盖可以包含删除和追加两个内部快照。
5. **分开结算和重读。** `verify_original_publication` 只接受原请求的发布证据。后继提交不能替原句成功，也不取消原句的成功。无法核实的请求保留未知结论及可能生效的文件。后续语句重新观察，独立决定是否仍需刷新。写后按当前公开身份重读，`install_observation` 防止迟到观察覆盖后来的投影。热缓存只复用匹配的对象身份，冷缓存由实际观察取得身份。
6. **保护实际在途工作。** 沿用 ADR-0294 第 6 条。按私有表与准确对象登记，首次发布前即保护已暂存的 T，原工作实际退出后才解除。取消一条语句不会解除另一条的保护。清理先核实归属和在途操作。按名 DROP 的迟到风险仍由运维在重用名字前核实。

## 接受的妥协（诚实记录）

同一目标可以重复计算并在提交时发生冲突。T 领先时完整覆盖 S 会增加读写量。写后重读增加一次观察，也可能独立失败。把这些成本留在实际发生冲突或需要接续的语句中，可消除正常路径的标记提交和跨语句重放。系统表不再给出进程内未决操作计数。升级前必须用旧版本删除旧 MV 并核实私有表清理，升级后按定义重建。没有旧协议迁移或原地修复入口。

## 何时重新评估

- 实际工作负载持续出现同目标竞争，且重复计算或完整覆盖已成为主要开销时，量化调度合并或保留变化历史的收益。
- Catalog 提供跨表原子条件提交或带对象身份的删除时，重新评估 T 与 S 之间的中断窗口和按名删除风险。
- 产品要求保留原语句计算路径或支持在线升级旧对象时，重新定义持久化证据、迁移与回滚边界。
