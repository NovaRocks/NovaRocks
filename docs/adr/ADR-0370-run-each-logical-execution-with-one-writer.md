---
id: ADR-0370
title: "Run each logical execution with one writer"
domain: [distributed-query-lifecycle, runtime-role]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0379
    scope: "Resolve only the deferred choice of merging node close records. Keep both cores, one writer, receive order, supervision and effective deadlines."
    link: "ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md"
  - id: ADR-0392
    scope: "Only preparation by the statement supervisor and stopping installation first at shutdown. Keep one writer, receive order, takeover and effective deadlines."
    link: "ADR-0392-wait-for-workers-before-planning-and-own-each-execution-from-acceptance.md"
  - id: ADR-0399
    scope: "Only the sentence of decision 4 about a panicking fetch loop. The source is dropped with its job and nothing is retained for it."
    link: "ADR-0399-let-the-execution-writer-own-split-assignment.md"
  - id: ADR-0406
    scope: "Only the synchronous construction work in rule 1 moves to the dispatch executor. Keep activation custody, online installation and writer supervision."
    link: "ADR-0406-settle-http-results-on-the-original-statement-and-drive-commands-independently.md"
partially-supersedes:
  - id: ADR-0211
    scope: "Only the plan to run FE logical executions on the common control runtime. Worker scheduling, settlement and custody remain unchanged."
    link: "ADR-0211-deterministic-control-runtime-and-task-ownership.md"
  - id: ADR-0218
    scope: "Only the transition to common runtime supervision for FE work in rule 7. Keep Worker credentials, launch restrictions and physical exit requirements."
    link: "ADR-0218-work-credentials-and-credentialed-entries.md"
  - id: ADR-0230
    scope: "Replace shared runtime hosting of FE attempts. Carry forward the receive order in decision 3 without the prepaid slots. ADR-0335 still supersedes the historical admission model."
    link: "ADR-0230-frontend-attempt-decisions-and-transport-custody.md"
  - id: ADR-0237
    scope: "FE host mechanisms in decisions 5 through 9. Keep pure decisions, query isolation, original work, delivery commitments and deadlines that can only shorten."
    link: "ADR-0237-pure-logical-execution-and-original-host-custody.md"
related:
  - "ADR-0355-supervise-role-coordination-separately-from-query-execution.md"
  - "ADR-0360-own-rpc-dials-in-the-pool-and-clean-up-dispatched-nodes.md"
  - "ADR-0340-query-failure-isolation-and-bounded-waits.md"
  - "ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md"
  - "ADR-0328-isolate-frontend-control-sends-and-observation-connections.md"
  - "ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md"
  - "ADR-0161-pure-local-programs-and-supervised-task-lifecycle.md"
date: 2026-12-22
provenance:
  - "discussion: 2026-12-22 single writer, receive order and cleanup after coordinator execution failure"
  - "reference: Trino bbef87d7675, EventDrivenFaultTolerantQueryScheduler.processEvents and ContinuousTaskStatusFetcher.scheduleNextRequest"
  - "reference: RisingWave 1853d73335, src/frontend/src/scheduler/distributed/query.rs"
code-anchors:
  - "novarocks/server/coordinator/src/coordination/running.rs (Running::install, Running::shutdown_until)"
  - "novarocks/server/coordinator/src/coordination/writer/run.rs (run)"
  - "novarocks/server/coordinator/src/coordination/writer.rs (Writer::step)"
  - "novarocks/server/coordinator/src/coordination/writer/cores.rs (Writer::command, Writer::drive)"
  - "novarocks/server/coordinator/src/coordination/jobs/scopes.rs (Scopes)"
  - "novarocks/server/coordinator/src/task_execution/subscription/read_record.rs (Reception::root_control, Reception::end_poll)"
  - "novarocks/server/coordinator/src/task_execution/closing/roster.rs (ClosingRoster::transfer)"
  - "novarocks/server/coordinator/src/task_execution/closing/record.rs (CloseRecord::publish, CloseRecord::settle)"
  - "novarocks/server/coordinator/src/coordination/supervision.rs (run, recover, Guard)"
  - "novarocks/server/coordinator/src/coordination/supervision/takeover.rs (run)"
  - "novarocks/query/statements/src/coordination/executor/consumer.rs (begin_supervised_failure)"
---

## 问题

FE 如何让并发到达的 Task 状态和 Root 封口按接收次序决定结果，并在负责协调的代码失效后继续关闭节点、保住已交付的结果？

## 背景与执行事实

一条语句可以分几段做分布式计算。每段称为一次逻辑执行，最多启动一轮 attempt。逻辑执行核心决定是否启动、何时交付、计算是否就绪和如何结束。attempt 核心决定如何创建和更新 Task、接续状态流、重试和关闭节点。两个核心只处理显式时间和输入事实。

例如 Root 已完成，另一个节点发来的帧报告 Task 失败。若 FE 先收到这帧，再请求封口，就要先应用失败。若封口已经判定成功，迟来的帧不能改写这次判定。网络读取、解码和执行作业的速度各不相同，用解码完成次序处理就可能颠倒这两个结果。

| 持有者 | 负责的事实 |
|---|---|
| 语句监督服务与注册表 | 原语句的准备、登记、授权启动、移除和退出观察。一段执行的故障交回原语句 |
| 每段执行的 Tokio 任务 | 外层监督保管两个核心、消息、作业、激活材料、尾部工作和关闭进度。只有内层写者可以借用并推进两个核心 |
| 发送、读流等作业 | 实际 I/O 和结果。发送方能报告提交，只有对端能确认操作生效 |
| 消费端与语句 | 消费端记录末页交出、Internal Ready 被接受或完成答复发出。语句单独裁决首因、成功与外部效果 |

## 考虑过的选项

- **每段执行一个写者，采纳。** Trino 的 `EventDrivenFaultTolerantQueryScheduler` 串行处理事件，RisingWave 的批调度把查询和取消放在同一任务中推进。这里也让并发工作只交回事实。失效后的节点关闭可能要等回报或重试，因此监督层在原任务中继续运行。
- **两个任务各推进一个核心，成本否决。** 可独立调度两个核心，但要为交接预留位置、等待发布确认，失效时还要向另一方转交清理责任。只换调度器仍有这些成本。
- **按解码完成次序处理帧，设计否决。** 可以省去占位，却允许封口越过已收到的失败。
- **同时合并两个核心，待评估。** 可少存一份关闭状态，但会同时改变协议决定与执行方式，难以分开核对两类变化。

Trino 的 `ContinuousTaskStatusFetcher` 为每个 Task 串行发起状态请求。NovaRocks 按节点订阅增量，断开后从已应用的修订号续接。读流作业要等写者应用完一帧才读下一帧，以便重连沿用准确的进度。各节点不共用读帧许可。

## 裁决

1. **一段执行，一个写者。** 注册表提交后才启动逻辑核心。构造 attempt 和扫描源的激活作业在数据运行时完成，把材料放入外层保管的位置再通知写者。构造材料期间不持进程登记锁。写者在协调运行时推进两个核心，跨核心输出在同一步直接交接，封口和 Root 终态控制按下一条排序。
2. **读到即占位。** 每代订阅至多一帧在途。读取作业在一次网络 poll 前登记，读到帧先占位，再在锁外解码、核对身份并填回。收取期间到达的封口和终态控制暂存。最后一个 poll 结束时，在同一把锁内把暂存请求排到已有占位之后，即使它返回 Pending 也立即排入。空位只挡后续帧和这两类控制，取消、发送回报与注册表询问照常处理。封口轮到时立即判定，证据不足就逐帧再判，首个确定结果生效。
3. **先应用结果，再结清退出。** 写者每轮先收取已结束的作业，再读取时间，圈定这一批已到达的消息。先应用结果，再处理相应的 join。按输出次序执行短动作，先开放输出再发布失败，先记终止时刻再释放资源。等待、I/O 和慢析构交给作业。业务和清理各有一个 `JobScope`，停止业务后仍能启动关闭作业。
4. **作业失败归原动作。** 没有最终结果就退出的作业按内部失败结算，join 只证明作业退出。发送作业开始后 panic 且没有结果时，保留 FE 内部失败和远端结果未知这两项事实，不重放业务操作。关闭作业出现这种故障就记为未确认。取批循环自身 panic 时，由回收器保管原件，扫描源关闭记为未证实。作业已交出最终结果再 panic 时，由外层监督收尾。
5. **写者失效按交付记录处理。** 写者 panic、核心报错或请求监督收尾时，外层停止使用两个核心。先将内部失败交给原语句的首因裁决，再通知消费端。仅预留末页位置时仍要交付失败。已交出的末页、已接受的 Internal Ready 和已发出的完成答复都不撤回、不重发。语句尚未封定成功时仍可因这次错误失败。外层停止业务，接续已领取的尾部工作和释放进度，等待实际退出。
6. **先登记派发，再按节点接续。** 创建头发出前登记节点。已选的 Release 或 Abort 保留原请求和操作号。先结算原发送，允许重试才退避重发。创建头已派发、尚未选定关闭操作的节点用预先冻结的 Abort。未派发或已确认关闭的节点无需补发。遇到确定的建连错误时停止重试，记为未确认。各节点独立推进。
7. **按有效期限结算。** 节点清理期限从首次清理决定起按 `query.remote-task.max-error-duration` 计算。关闭回报在节点锁内取时并入队。判断到期前，写者先逐个获取到期节点的锁并收齐回报。只有入队时刻严格早于生效期限的有效回执才算确认。期限只能缩短，已排队尚未结算的回报也按较早期限判断。迟到回报仅用于诊断和结清原发送代。语句的 `task.termination-timeout` 先到期时，语句结束等待。协调运行时继续推进节点关闭，`QueryReaper` 在数据运行时等待原任务退出。
8. **区分单段失效和共享故障。** 单段监督层本身失效时，析构守卫交付失败，剩余 join 和未证实退出的原件移交回收器。已启动的关闭作业仍在原运行时推进。未收到关闭的 BE 按原 `task.client.timeout` 判断失联。共享语句监督根损坏仍按进程故障处理。停机先停止安装，沿剩余期限等待执行任务，列出尚未退出的执行。

本条部分替代 [ADR-0237](ADR-0237-pure-logical-execution-and-original-host-custody.md) 裁决 5 至 9 中的 FE 宿主机制，保留纯决定、已交付承诺、原工作和实际退出。[ADR-0211](ADR-0211-deterministic-control-runtime-and-task-ownership.md) 与 [工作凭证 ADR-0218](ADR-0218-work-credentials-and-credentialed-entries.md) 中 FE 接入共同监督的安排由此替代，BE 的运行时和凭证规则保留。[ADR-0230](ADR-0230-frontend-attempt-decisions-and-transport-custody.md) 的历史准入机制已由 [ADR-0335](ADR-0335-admit-statements-once-and-release-on-consumption.md) 取代。这里替代其共用运行时承载 FE 的方式，沿用裁决 3 的接收次序，取消预付位置。

按 [ADR-0355](ADR-0355-supervise-role-coordination-separately-from-query-execution.md) 的复核要求，原命令仍由语句持有，分离时只交接等待。连接池继续负责首拨。控制和长订阅的调用、驱动和重连在协调运行时，普通发送、短观察和 Root 数据在数据运行时，见 [ADR-0360](ADR-0360-own-rpc-dials-in-the-pool-and-clean-up-dispatched-nodes.md) 和 [ADR-0328](ADR-0328-isolate-frontend-control-sends-and-observation-connections.md)。节点接管与关闭沿用 [ADR-0161](ADR-0161-pure-local-programs-and-supervised-task-lifecycle.md) 和 [ADR-0350](ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md)，语句结算与清理边界见 [ADR-0198](ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md) 和 [ADR-0340](ADR-0340-query-failure-isolation-and-bounded-waits.md)。

## 接受的妥协（诚实记录）

队列不另设容量，消息量随在途作业和订阅数增长。各流可以独立等帧，未应用的帧总量也会随节点数增加。一个大帧尚未填回时，后续帧和封口仍要等。核心遍历大图会和心跳竞争协调线程。FE 不再使用共用控制运行时的预付账本，也失去了相应的容量和调度指标。创建头登记后若写者在发出前失效，未收到创建的节点可能多收到一次幂等 Abort。

## 何时重新评估

- 若大图或集中追平持续推迟心跳、取消或中止，按实测时间复核核心的调度位置。若两个核心需要独立进度且收益覆盖交接与失效处理成本，再评估分开调度。
- 若多个节点的未应用帧造成实际内存压力，按帧占用与等待时间复核背压，避免让空闲流占满其他节点的读取额度。
- 若协议与逻辑执行可以共用一份关闭决定，且能独立核对封口、结果交付与失效接续的语义，再评估合并两核心或关闭记录。
