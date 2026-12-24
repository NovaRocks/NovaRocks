---
id: ADR-0383
title: "Derive upstream demand from edge closures"
domain: [distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-supersedes: []
related:
  - "ADR-0161-pure-local-programs-and-supervised-task-lifecycle.md"
  - "ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md"
  - "ADR-0370-run-each-logical-execution-with-one-writer.md"
  - "ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md"
date: 2026-12-24
provenance:
  - "discussion: 2026-12-24 exchange demand, upstream retirement and the FLUSHING task state"
  - "reference: Trino 2162c006a71, PipelinedStageExecution, PipelinedQueryScheduler, HttpRemoteTask, SqlTaskExecution"
code-anchors:
  - "novarocks/coordination/attempt/src/stage.rs (EdgeOpenTracker)"
  - "novarocks/coordination/attempt/src/execution.rs (output_unneeded, propagate_demand, reconsider_after_custody)"
  - "novarocks/coordination/attempt/src/core/observations.rs (settle_observation_losses)"
  - "novarocks/coordination/attempt/src/remote_task.rs (begin_normal_stand_down)"
  - "novarocks/execution/types/src/status.rs (TaskState)"
---

## 问题

下游提前结束后，FE 凭什么判断上游 Task 还有没有人需要？判断生效时，已经发出的更新和同一轮收到的断流怎样处理？

## 背景与执行事实

以 `LIMIT` 为例。扫描 U 经边 E1 供给 M，M 经边 E2 供给 C。C 取够行数后成功结束，M 和 U 都不必再算。若 U 还经边 E3 供给 D，就只能停掉 M，U 要继续服务 D。

- FE 为每条边记录成员，以及哪些目的端已经安装、哪些已经关闭。一个 Task 与成功相容地结束，或者被停供，就在它的每条按需入边上关闭自己这个目的端。关闭不会撤销。
- 严格边要求读完全部数据，不接受提前关闭。
- 一条边的两端各是一个片段的全部 Task，所以同一片段的生产者面对相同的目的端。
- NovaRocks 的发送算子要等下游收完数据才退出。普通 Task 计算结束时，输出也已交完。只有向 FE 交结果的 Root 例外，而 FE 自己知道读到了哪里。
- 生产者主动推送数据，所以撤回必须说明是哪条边的哪个目的端。

## 考虑过的选项

- **看各条出边的关闭记录，采纳。** 事实已在边上，同一轮里就能走完多跳上游。
- **按 Stage 汇总 Task 状态，设计否决。** 它与关闭记录讲同一件事，却要另立规则保持一致。按下游 Stage 只检查一次还会漏判，例如当时有一个 Task 尚未被 Worker 接管。
- **保留 `FLUSHING`，由 Worker 上报后取消上游，成本否决。** Trino 的计算线程把结果写进输出缓冲就能结束，下游之后再取，因此确有“算完但没取完”的一段时间，调度器在下游进入该状态时取消上游。NovaRocks 的普通 Task 没有这段时间，要用它就得新增“输入全部耗尽”的信号，而 Worker 之间已能自行停止上游。
- **等 Worker 确认取消后再停更上游，设计否决。** 每一跳都多等一次往返。Trino 也先在本地把 Stage 改为已取消，再通知远端。
- **停供后继续追问旧关闭是否生效，设计否决。** 每个操作都能有确定结论，但一条无人关心的关闭会在到期时使查询失败。Trino 发出取消后不再发送 Task 更新，只重试取消本身。

## 裁决

1. **一个 Task 是否还被需要，只看它的各条出边。** 每条出边上的每个目的端都已关闭，它才无人需要。不从 Task 或 Stage 的执行状态推断。没有出边的 Task 不适用这条规则，严格边上的未结束 Task 不停供，失败也不算关闭。

   必须取得终态的 Task 若尚未证实被 Worker 接管，先保留原创建。创建回执或有效状态首次证实接管时，单独再判一次这个 Task。

   判断沿边传到没有新变化为止，先于同一轮的断流裁决、重试和到期。已无人需要的节点失联不会使查询失败，仍有活跃工作、严格读取或必需终态的节点照旧失败。正常收尾或失败清理开始后不再传播，由节点关闭统一处理。

2. **停供一个 Task，就停止它的全部更新，只剩一次整项取消。** 未放行的 Split、动态过滤、开边和关闭全部丢弃，已放行的停止重试和到期。仍在途的发送按 [ADR-0379](ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md) 第 1 条收取唯一回报，不补造结论。Worker 证实接管且 Task 未到终态时，才发送取消，取消沿用自己的重试和期限。

   生产者只要还服务别的目的端就没有停供。它的关闭按原操作号和原成员重试，迟到的开边不能重新打开已关闭的目的端。

3. **Task 状态只包含 Worker 真正会上报的状态。** 没有产生者的状态不进协议。`FLUSHING` 因此移除，枚举编号和名称保留不复用。`FINISHED` 仍要求输出责任完成，并且实际执行已经停止。

## 接受的妥协（诚实记录）

停供后，旧关闭是否到达可能永远没有结论，排查时只能看随后的整项取消。一轮可能走完整条受影响的上游路径，尚未测量这部分耗时。查询详情也不能区分“仍在计算”和“只剩输出未交完”。

## 何时重新评估

- 若一条边只连接两端的部分 Task，改为按生产者实际连接的目的端判断。
- 若 Task 能在输出交完之前结束计算，或某个调度决定需要“输入已耗尽”，连同 Worker 的真实信号一起设计状态。
- 若关闭的确认有了开边核对以外的读者，重新评估停供后能否放弃这份结论。
