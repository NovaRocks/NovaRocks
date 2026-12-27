---
id: ADR-0379
title: "Own remote operations and node closure in the attempt"
domain: [distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0123
    scope: "Retire the separate cumulative TaskUpdate error duration, including its expiry and tuning guidance. Keep the sequence watermark and immutable replay."
    link: "ADR-0123-task-update-watermark-retry-delivery.md"
  - id: ADR-0370
    scope: "Resolve only the deferred choice of merging node close records. Keep both cores, one writer, receive order, supervision and effective deadlines."
    link: "ADR-0370-run-each-logical-execution-with-one-writer.md"
related:
  - "ADR-0315-resume-task-observation-by-source-revision.md"
  - "ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md"
date: 2026-12-23
provenance:
  - "discussion: 2026-12-23 remote operation ownership, status stream recovery and node closure"
  - "reference: Trino bbef87d7675, HttpRemoteTask, Backoff, QueryManagerConfig"
code-anchors:
  - "novarocks/coordination/attempt/src/remote_operation.rs (SendState, Replay)"
  - "novarocks/coordination/attempt/src/remote_task.rs (RemoteTask)"
  - "novarocks/coordination/attempt/src/remote_node_execution.rs (RemoteNodeExecution, SelectedClose)"
  - "novarocks/coordination/attempt/src/core/turn.rs (Core::advance)"
  - "novarocks/coordination/attempt/src/core/closing.rs (Core::select_close, Core::receive_close)"
  - "novarocks/coordination/attempt/src/convergence.rs (RemoteConvergence::take_closure)"
  - "novarocks/coordination/types/src/logical_port.rs (RemoteClosure, AttemptToLogicalBody)"
  - "novarocks/coordination/attempt/src/observation/retry.rs (CoveredRetryBudget::failed)"
  - "novarocks/coordination/attempt/src/observation/controller.rs (CoveredSubscription::observe)"
  - "novarocks/server/coordinator/src/task_execution/subscription/reader.rs (next_frame)"
  - "novarocks/coordination/attempt/src/execution/split.rs (settle_split)"
---

## 问题

当 Task 终态、需求撤回和 RPC 回报先后次序不定时，FE 由谁决定是否重发、何时结束观察，以及哪些节点已经关闭？

## 背景与执行事实

一次操作可以发送多次，一次发送也可以带多个操作。例如 BE 已接收一批 Split，FE 在收到回执前断开了连接。FE 知道本次调用已结束，却还不知道这批 Split 是否入队。若之后从状态流看到 Task 成功结束，FE 可以停止投递，仍不能据此填出接纳位置。

| FE 组件 | 管理的事实 |
|---|---|
| `RemoteTask` | 一个 Task 的创建、普通更新、撤回和取消。普通更新与撤回各有一个独立位置，避免撤回被受阻的更新挡住 |
| `RemoteNodeExecution` | 同一查询执行在一个 Worker 进程上的共享创建头、可能已生效的历史、选定的关闭操作及回执 |
| `Dispatch` | 按发送代和操作号找到原记录，按时间查找到期和可重试的操作 |
| 读流作业与 `CoveredSubscription` | 作业等待下一帧。订阅按节点维护代次、重连和连续失败，按[已应用的源修订号](ADR-0315-resume-task-observation-by-source-revision.md)续接 |
| 逻辑执行核心 | 决定何时收尾，向 attempt 核心交付正常或中止模式及远端清理截止时刻 |

## 考虑过的选项

- **在原操作上串行重发，采纳。** Trino 的 `HttpRemoteTask` 通过一次更新的回调安排后续发送。这里批内逐项处理，仍由各操作的拥有者保管重放条件。
- **同一发送先报未知、再补成功，设计否决。** 晚到的成功看似能避免重放，但单次 RPC 返回或超时就已结束，没有第二个回报来源。
- **两个核心只统一关闭操作号，设计否决。** 虽能复用请求，两边仍可各自决定何时停发和是否已经关闭。若全交给逻辑执行核心，便要把创建、逐项回执和发送历史也交给它。两种做法都拆散了同一节点的协议判断。
- **固定断流次数，设计否决。** 快速拒绝连接时能更快报错，但相同长度的网络中断可能因拒绝速度不同而成败各异。沿用 Trino `Backoff` 的连续失败时长和至少三次失败，短窗口也能容忍前两次抖动。Trino 一次状态长轮询成功即可重置计时，持续订阅则需要确认进展，避免反复开流、重放相同帧就能一直延长等待。
- **在核心计算静默，成本否决。** 便于统一查看空闲时长，但每次都要从读流作业取得快照，扣除等许可的时间，再核对两边的读进度。作业本身知道何时真正开始等下一帧。
- **向 Split 调度逐次报告未知，设计否决。** 能提前通知网络异常，但调度端既没有接纳水位，也无权重放。此时释放投递责任会漏掉最终结果，再由调度端重试则与 Task 的重放竞争。

## 裁决

1. **一个操作一份记录，每次发送逐项回报一次。** 上次回报后才可重发，沿用原操作号、目标、载荷和截止时刻。业务操作的期限从首次可发时算起，等待连接和退避都计入。后来一次确定未发不能消除先前的未知。同轮先传播已收到的需求变化，再处理发送计时器。停发时立即移除期限和重试索引，仍在途的保留对应关系，按原发送代收取唯一回报。终态可以停止重发，真实接受、明确拒绝与协议错误仍各按原意处理。

2. **每个节点只选一次关闭操作。** attempt 核心依据创建历史作决定。确定从未建立的无需发请求。正常收尾、严格输入已排空、业务成功且创建头已确认才选 Release。需要中止或创建可能送达却未确认时选 Abort。正常收尾命令到达后业务才失败，尚未选定且需要关闭的节点用 Abort，已选 Release 的节点继续原操作。即使全局收尾晚于本节点到期，也不重启已停发的关闭操作。

   整个节点已无需求且创建头未确认时，可提前 Abort。若提前 Abort 先于创建到达，创建头可能返回 `NodeExecutionTerminalReceipt`，随该头被拒的同批 Task 创建可能返回 `NodeExecutionNotEstablished`。只有原发送代的这两种预期拒绝可以结清而不使查询失败。这些拒绝不能证明关闭。若同节点仍有业务，已经失去需求却可能送达的 Task 创建仍按原请求重放，确认接管后再单独取消。

   有效期限取选定关闭时的节点期限与已知全局期限中较早者。严格早于有效期限交入的回执先核对再判缺失，到点或更晚的只作诊断和结清。有效关闭回执、确证原进程已替换、确证从未建立，三者任一可结束该节点的跟踪。写者失效时，监督层依[单写者规则](ADR-0370-run-each-logical-execution-with-one-writer.md)从独立名单接续，不再读取核心。这里合并的仅是两个核心里的关闭记录。

   节点创建与关闭只向逻辑执行核心报告三个汇总事实。每个节点都已确认创建头或已无需求时报告 `HeadersReady`，无需等待提前 Abort 的回执。收到收尾命令后，关闭证据齐备就报告 `AllClosed`，到全局期限仍有缺失才报告 `TrackingEnded`。逐节点明细留给宿主的统计和诊断。

3. **读流作业判断静默，attempt 核心按连续失败时长放弃观察。** BE 的书签间隔为 1 秒。拿到读许可后等满 5 秒仍无帧，相当于连续错过五个书签间隔，作业报告一次可恢复的断流。帧与计时器同时就绪时先读帧。任何有效帧都结束本次等待，只有当前代首次追平或书签序号推进才清除连续失败记录。开流成功、普通状态帧和重复书签都不能清除它。

   [ADR-0350](ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md) 第 7 条的 `query.remote-task.max-error-duration` 默认 60 秒，也用于状态订阅。每次可恢复失败时，若本轮已有至少三次失败且距首次失败已满窗口，才放弃观察。窗口届满时仍在进行的连接可以继续等本次结果。若订阅得到其他进程的答复，立即结束对原进程的观察，关闭仍须单独取证。

4. **每批 Split 只通知一次最终结果。** 沿用 [ADR-0123](ADR-0123-task-update-watermark-retry-delivery.md) 的序号水位和原件重放，移除 TaskUpdate 专用的累计错误时长。原操作的截止时刻也按第 3 条的配置计算，受语句期限约束。只有经核对的回执能证明已接受。明确拒绝原样报告。目标停止接收但终态未明时保留投递关系，若最终仍未知，正常撤回或成功终止时报告「目标不再需要」，失败或业务停止时报告「本地停止」。停发时退避中的批次立即结清，在途批次先收回报。

## 接受的妥协（诚实记录）

只靠状态订阅发现的进程崩溃可能要等一分钟以上才报错。订阅与远端操作共用配置，各自起算，缩短窗口也会缩短操作的重试时间。BE 另按本地失联时间决定放弃，两端没有固定先后顺序。核心看不到正在等待的帧已经静默多久。Split 调度也看不到中间重试，排查须查看原操作和最后一次断流原因。

## 何时重新评估

- 若实际中断的恢复时间和故障发现目标无法用同一窗口满足，按两类等待的实测分布评估独立配置。
- 若必须定位正在等待的流，且读作业能低成本暴露真实等待时长，再评估集中观察静默的收益。
- 若 RPC 改为一次调用返回多轮独立确认，或调度端必须在 FE 重启后接续投递，重新定义回报、去重与重放责任。
