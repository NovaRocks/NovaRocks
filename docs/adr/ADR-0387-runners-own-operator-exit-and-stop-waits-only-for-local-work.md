---
id: ADR-0387
title: "Runners own operator exit, and stopping waits only for local work"
domain: [pipeline-execution, distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-superseded-by: [ADR-0393, ADR-0397]
partially-superseded-by-scope:
  ADR-0393: "The Root output row of the execution facts. Root output has no background work."
  ADR-0397: "Rule 3 where a stopped sender sends at most one stop notice. It sends none. Waiting only for local calls remains."
partially-supersedes:
  - id: ADR-0311
    scope: "Rule 3 for a stopped sender: retained units no longer wait for custody or route-retirement evidence. Normal completion still needs custody."
    link: "ADR-0311-fund-complete-exchange-unit-byte-ranges.md"
  - id: ADR-0159
    scope: "Rule 10: FinishWatch and RecheckAfter are gone. An exit is woken by its own waiter only."
    link: "ADR-0159-driver-polled-connector-scan-streams.md"
  - id: ADR-0209
    scope: "Rule 7 where peer facts settle a remote stop debt. A stopped sender owes the peer nothing. Waiting for the original Task stop after a peer failure remains."
    link: "ADR-0209-receiver-authorized-exchange-units-and-shared-wait-graph.md"
  - id: ADR-0218
    scope: "Rules 3 and 6 for operator exit. Work that returned, failed or panicked has exited and is not retained as unproven."
    link: "ADR-0218-work-credentials-and-credentialed-entries.md"
  - id: ADR-0340
    scope: "Unresolved exits for operator work. Root producer cleanup, query isolation and bounded statement waits remain."
    link: "ADR-0340-query-failure-isolation-and-bounded-waits.md"
related:
  - "ADR-0187-receiver-owned-steps-and-single-task-conclusion.md"
  - "ADR-0320-cancel-scan-reads-without-waiting-for-file-io.md"
  - "ADR-0361-assemble-local-pipelines-and-transfer-prepared-drivers.md"
  - "ADR-0378-run-worker-node-executions-with-one-writer.md"
date: 2026-12-24
provenance:
  - "discussion: 2026-12-24 operator exit, stopping while a peer is unreachable and unstarted runners"
  - "reference: Trino 2162c006a7, Driver.destroyInternal and HttpPageBufferClient.close"
  - "reference: Impala d757d3dfe5, KrpcDataStreamSender::Channel::Teardown"
  - "reference: Velox b13eb8ea91, Task::terminate"
code-anchors:
  - "novarocks/execution/kernel/src/exec/pipeline/operator.rs (Operator::begin_exit, Operator::poll_exit, ExitReason)"
  - "novarocks/execution/kernel/src/exec/pipeline/operator_exit.rs (ExitWait, OperatorOwner)"
  - "novarocks/execution/kernel/src/exec/pipeline/global_driver_executor.rs (DriverRunner::exit_step, GlobalDriverExecutor::submit)"
  - "novarocks/execution/kernel/src/runtime/task/io/exchange_stream_sender.rs (ExchangeStreamSender::stop)"
  - "novarocks/worker/src/coordination/execution_job.rs (ExecutionJob::drive)"
---

## 问题

一个 Task 停下时，算子、发送流和后台读写各自还有工作。谁负责把它们推进到结束，什么时候可以说本机已经退出，对端不应答时又该等多久？

## 背景与执行事实

| 参与者 | 退出时还可能有的工作 | 结束的依据 |
|---|---|---|
| 普通算子 | 无，析构即可 | `poll_exit` 直接返回 |
| Scan 源 | 当前分片、预读窗口 | `ScanChunkStream::close` 返回 |
| 写入与收尾 | 写任务在关闭或删除文件 | 任务句柄返回，不论成功、出错还是 panic |
| 发送流 | 本机在途的数据和登记调用 | 调用数归零 |
| Root 输出 | 输入仍在生产池里 | 生产作业返回 |

执行线程不能阻塞，所以退出是一次启动加若干次轮询，中间靠唤醒继续。一批 Runner 也可能没有机会运行。准备在建批之后失败，启动前收到停止，或执行器拒绝提交，都会留下这样的 Runner。

停止原因影响算子怎样收尾。共享构建的一个消费者提前满足需求，只撤回自己的需求。取消则要停下整份共享状态。失败要先把原因记到共享对象上，再放开其他等待者。

## 考虑过的选项

- **停止时等对端确认，设计否决。** 能精确知道对端何时归还窗口。但对端失联时，本机 Task 会一直留住内存和位置。Trino、Impala 和 Databend 都只结束本机请求，对端靠自己的停止路径退场。
- **清理出错后保留原件，设计否决。** 可以避免误报退出。但保留不能让清理成功，Task 不结束，资源也不归还。Trino 逐个关闭算子，捕获每个错误后继续。
- **单个同步 `close`，设计否决。** 接口最小。但 Trino 的线程可以等写入中止，这里的执行线程不可以。
- **只靠析构，设计否决。** Databend 的 `Processor` 如此。写入中止要删文件，析构做不到异步等待。
- **没有启动的 Runner 交回执行器收尾，设计否决。** 执行器拒绝往往是因为正在关闭或内存不足，此时不能再依赖它。Velox 也由终止 Task 的一方直接关闭未运行的 Driver。
- **析构大块状态时分片让出，待评估。** 释放很大的哈希表会连续占用执行线程，目前没有测量支撑分片的成本。

## 裁决

1. **两个入口，返回就是结束。** 算子退出只有 `begin_exit(reason)` 和 `poll_exit(cx)`。Runner 按 source 到 sink 的次序各启动一次，再轮询全部算子，直到都返回。返回错误或 panic 同样是结束。每个算子的第一个清理错误上报一次，其余写日志，别的算子继续退出。Runner 在原 Task 的内存范围内析构 Driver，然后归还执行器位置，最后计入组停止。
2. **等待靠唤醒，先登记后检查。** 等待者把 `cx` 登记到自己真正等的对象上，再检查一次条件。没有定时复查，也没有轮询线程。停止与停放同时发生时，Runner 要么在停放前看到停止，要么被唤醒。
3. **停止不等对端。** 发送流停止时丢弃未接管的数据，取消本机调用，最多发一次停止通知，然后只等本机调用归零。通知不持有 Task 的任何对象，结果只写日志。对端的窗口在通知到达或接收端自己关闭时归还。正常完成仍要等接收方接管全部数据。
4. **没有启动的 Runner 归执行作业。** 提交要么接手整批，要么原样退回整批。执行作业用同一个 `exit_step` 推进退回的、从未提交的以及启动中途失败留下的 Runner。准备失败时先提交原因，再推进回滚。等待期间不占阻塞线程。
5. **退出原因只说明为什么停。** `Finished` 归还游标。`DemandEnded` 只撤回自己的需求，也只用于被下游提前结束的那段前缀。`Canceled` 停止共享对象。`Failed` 先在共享对象上记录原因再释放。正常退出途中收到取消，不再重新启动退出，由各等待对象自己响应停止。
6. **清理错误不改写已有结论。** 尚无结论的 Task 因清理错误失败。已经由同伴失败中止的 Task 保持中止，清理错误只作诊断。计算中的原始失败仍可替换派生的中止。

## 接受的妥协（诚实记录）

清理出错的算子可能泄漏一部分资源，例如删不掉的暂存文件会成为孤儿。日志写明来源，由孤儿文件清理处理。

停止通知丢失时，对端要等到自己的 Task 停止才归还窗口。这段时间里，窗口仍占用接收端的额度。

退出没有总期限。本机工作一直不返回时，Task 仍会留住，由 `task.termination-timeout` 标为已分离。这种情况按本机缺陷调查。

## 何时重新评估

若测量显示析构大块状态明显拖慢同进程的其他查询，由对应算子在 `poll_exit` 中分片释放。若接收端窗口因丢失的停止通知长期紧张，比较接收端提前探测发送方失效的成本。若出现必须由对端确认才能保证结果正确的停止，应在发布或提交协议中表达，不恢复算子退出对它的等待。
