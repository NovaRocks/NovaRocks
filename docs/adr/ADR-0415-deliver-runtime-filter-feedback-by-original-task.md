---
id: ADR-0415
title: "Deliver runtime filter feedback by original task"
domain: [runtime-filter]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0391
    scope: "Rule 3 only for broadcast membership feedback to the coordinator. Backend artifact routing, coverage and wait eligibility remain active."
    link: "ADR-0391-derive-runtime-filter-completion-from-join-distribution.md"
partially-superseded-by:
  - id: ADR-0421
    scope: "Remote notification when an ordinary broadcast replica has no artifact. Single FE authority and whole Task feedback acknowledgement remain active."
    link: "ADR-0421-collect-join-membership-by-task.md"
date: 2026-12-26
provenance:
  - "discussion: 2026-12-26 runtime filter publishers, final reads and whole-response limits"
code-anchors:
  - "novarocks/server/coordinator/src/runtime_filter/compiler.rs (compile_feedback_declaration)"
  - "novarocks/execution/worker/src/runtime_filter/domain/session.rs (FeedbackDelivery)"
  - "novarocks/coordination/worker/src/coordination/dynamic_filters.rs (TaskDynamicFilters)"
  - "novarocks/coordination/attempt/src/execution/dynamic_feedback.rs (DynamicFeedback)"
  - "novarocks/server/coordinator/src/runtime_filter/feedback.rs (admit_task_feedback_from)"
  - "idl/novarocks/service.proto (FetchTaskDynamicFiltersResponse)"
---

## 问题

当一个 Task 同时承载多个过滤域、一个广播构建又有多个完整副本时，FE 应从哪里读取，何时可以确认读取进度？

## 背景与执行事实

Join 决定构建需要哪些输入。广播的完整副本各自能覆盖全部键，分区构建需要汇集所有原生产者。完整域能排除不匹配的行，部分键集会误删合法匹配。FE 用逻辑域裁剪 Split，BE 独立向消费者交付物理产物。两条路径的终态和到达次序可以不同。

| 对象 | 身份和职责 |
|---|---|
| 发布来源 | FE 从实际放置及完整路由选出每条通道的进程和本地原生产 Task。Worker 按安装的绑定分发终态。 |
| Task 公告 | 版本在同一 Task 内递增。多个通道可以共用一个公告进度，后一个通道无法代表先前通道的内容。 |
| 读取与确认 | Worker 按通道保留未确认的内容。FE 每个 Task 各有一条读取和准入进度，下一次读取带上已成功处理的版本。 |

## 考虑过的选项

- **采用单来源和整份读取**。Trino 484 的广播过滤只需一个完整来源，DynamicFiltersCollector 按过滤器保管域，DynamicFiltersFetcher 随远端 Task 独立推进。这里沿用这种分工，保留本地的 gRPC 传输与尝试身份。
- **设计否决，仅保留最近一次发布**。状态合并能省去重复通知，但独立通道的终态不能相互覆盖。收到一个版本的公告也无法推断其中任何通道的键集。
- **成本否决，广播多来源竞速**。较快的副本可能更早解除等待，但还要处理多份安全却表示不同的域，区分一个副本不可用和所有副本不可用，增加传输和协调。
- **成本否决，分页确认**。能支持更小的单次响应上限，但需要跨页保留稳定快照并处理部分回复、重试和确认。先保留协议的整份交付边界。

## 裁决

1. **每条通道一个 FE 来源**。普通广播按参与者和本地原生产 Task 的有序键选择完整直送方。分区汇聚使用汇聚方本地的生产 Task 承载，完整性仍取决于全部构建贡献。必需范围只接受唯一原生产者的准确存在性。普通不可用或全域只结束各自通道。来源沉默时不改选。
2. **按通道留存，按 Task 确认**。绑定与终态任一可先到，配对后仅交付一次。Worker 在串行接纳时分配版本，提交后才允许读。终结时冻结已提交的未确认内容，随原协议记录清退。已选读持有原引用。没有末次确认也能退出。
3. **整份处理成功才推进**。同一 Task 同时只推进一次读取或准入。实际版本可高于触发版本。每项核对原尝试、Task、契约和终态，重复的相同终态幂等，矛盾终态报错。任一项失败，已准入项保留，整份不确认。有待取公告而空答属于协议错误。瞬时失败按原重试策略由时钟独立唤醒，关闭后不再交出新动作。
4. **分别检查列表与完整响应**。域列表含字段标签与长度前缀，受协议的 16 MiB 限制。完整 protobuf 含身份、版本及列表，须同时符合 BE 编码和 FE 解码上限。任一端配置过小就按原 RPC 错误失败，不截断、不确认。首批等待到期只结束这次等待，SQL 期限独立生效。

## 接受的妥协（诚实记录）

指定来源可能较慢，甚至在提交前终结。其他副本仍能沿原路由帮助 BE，但其结果不会替代 FE 指定来源。归并后没有适用产物时对远端订阅的通知范围保持原状。多个 Task 可并发持有响应，冻结内容也可能一直保留到协议清退。整份响应可能超过某端的小配置，即使其中每项单独都能通过。

## 何时重新评估

当同次查询能证明其他完整副本持续显著早于指定来源，且首批等待影响总时延时，再评估多来源竞速。合法部署若在默认容量下无法整份交付，或业务必须在较小配置下交付多项，重新评估分页和跨页快照。若冻结保留或并发读取成为实际内存压力，按在途和留存的实测占用复核生命周期。
