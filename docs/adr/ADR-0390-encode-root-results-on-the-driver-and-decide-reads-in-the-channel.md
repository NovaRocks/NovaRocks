---
id: ADR-0390
title: "Encode Root results on the driver, and let the channel alone decide reads"
domain: [pipeline-execution, distributed-query-lifecycle, memory-governance]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0340
    scope: "Rule 5, the Root producer row of rule 4 and the Root worker thread panic in rule 1. Query isolation, bounded waits and local observation of Task and node execution remain."
    link: "ADR-0340-query-failure-isolation-and-bounded-waits.md"
  - id: ADR-0365
    scope: "Rule 3 for Root: the driver encodes and publishes, and a tail segment nobody has read can still grow. Watermarks, growth checks and ACK order remain."
    link: "ADR-0365-pace-exchange-and-root-input-by-retained-bytes.md"
  - id: ADR-0187
    scope: "The Root input permit carried by RawInput. Receiver custody of refused and accepted input remains."
    link: "ADR-0187-receiver-owned-steps-and-single-task-conclusion.md"
  - id: ADR-0387
    scope: "The Root output row of the execution facts. Root output has no background work, so its exit completes at once. Every rule remains."
    link: "ADR-0387-runners-own-operator-exit-and-stop-waits-only-for-local-work.md"
related:
  - "ADR-0277-third-party-encoding-buffers-use-transport-headroom.md"
  - "ADR-0337-account-query-growth-before-allocation.md"
  - "ADR-0378-run-worker-node-executions-with-one-writer.md"
date: 2026-12-25
provenance:
  - "discussion: 2026-12-24 Root result production, node release and FE abandonment"
  - "reference: Trino 2162c006a7, TaskOutputOperator.addInput, PartitionedOutputBuffer and TaskResource.getResults"
code-anchors:
  - "novarocks/execution/kernel/src/exec/operators/root_result_sink.rs (RootResultSinkOperatorFactory)"
  - "novarocks/execution/kernel/src/runtime/task/io/result.rs (RootResultWriter)"
  - "novarocks/execution/worker/src/root_result_writer.rs (RootSegmentWriter)"
  - "novarocks/worker/src/root_result_channel.rs (RootResultChannel::publish, RootResultChannel::begin_read)"
  - "novarocks/worker/src/coordination/root.rs (RootCustody, RootSeal)"
  - "novarocks/worker/src/coordination/access.rs (LastAccess)"
---

## 问题

查询结果由谁编码，按什么大小交给 FE，读取和确认由谁裁决，节点释放时又要等谁？

## 背景与执行事实

一次逻辑执行只有一个 Root Task，它的最后一个算子只有一个 Driver。结果按段保存在 Worker 的结果通道里，每段最多 1 MiB，有连续序号。FE 每次读取同时带上“已收下到哪一段”和“想要哪一段”。

| 参与者 | 独占的东西 | 交出的东西 |
|---|---|---|
| Root Sink | 当前输入、编码器、正在写的段、累计行数和写入合计 | 按次序发布的段，最后一个 End |
| 结果通道 | 段队列、已确认前缀、End、封读状态、两个发送位置 | 对每次读取的答复，可写通知 |
| 一次读取 | 一个发送位置，答复引用的数据 | 写完或断开时归还 |
| 节点写者 | 通道的登记，何时封读 | 封读之后仍能回答已确认前缀 |

End 可以随最后一段发布，也可以单独发布。没有 End 的结果是不完整的，FE 不会把它当成成功。响应在写出前已编码到传输层自己的缓冲，归属见 [ADR-0277](ADR-0277-third-party-encoding-buffers-use-transport-headroom.md)。

## 考虑过的选项

- **独立线程池编码，设计否决。** 编码不占执行线程。但全部查询的结果挤在少数线程上，作业还要自己处理排队、停止、panic 和逐阶段清理。Root 只有一个 Driver，没有需要合并的竞争。Trino 也在 Driver 上序列化输出。
- **攒满一段再发布，设计否决。** 段最大，读取最少。但上游很慢时，算好的行迟迟读不到。
- **每编完一行就切段，设计否决。** 首行最早可见。但段的大小由编码步长决定，读取次数会多出一个数量级。
- **确认由节点写者裁决，设计否决。** 能把确认与 Task 状态排在同一队列。但确认不改变 Task 的任何状态，每次都多一次往返，写者忙时还会拖住读取。
- **释放节点前等响应写完，设计否决。** 可以准确知道最后一次发送何时结束。但 FE 断网时，节点资源和停机都要等到连接保活超时。Trino 销毁输出缓冲时不等在途响应。
- **只有取到数据的读取才算 FE 仍在，设计否决。** 看起来更严。但 Task 准备很久时，一直在读的 FE 只会收到推迟答复，节点会误判它已离开。Trino 在返回任何结果时都刷新 Task 心跳。

## 裁决

1. **Driver 编码，没有后台作业。** Root Sink 独占写出器。手上没有未编完的输入、通道低于水位、Task 没有被内存池限制，三者都成立才向上游拉取。编码逐步推进，每步之后 Driver 检查时间片和停止信号。取消或失败时丢弃写出器，Sink 立即退出。编码的错误和 panic 按普通算子处理，只影响本 Task。
2. **段写满或输入编完才切。** 当前段达到 1 MiB、剩余空间放不下编码器的下一项、当前输入已经编完，出现任一种就发布。不为凑满一段等待下一批输入。
3. **没人读过的队尾段可以续写。** 新内容放得下就接在后面，End 也可以附上，判断和写入在通道的同一次加锁内完成。一段第一次提供给读取后不再变化，所以重读总是得到相同的字节。
4. **通道独自裁决读取。** 先占发送位置，再应用确认，最后取数。`AckOnly` 只说明前缀已确认，不表示 Task 的结论。封读之后的读取和确认都得到封读时的前缀。
5. **两种通知各叫醒一方。** 确认、封读和内存池恢复叫醒 Sink。发布、停止生产和封读叫醒等待中的读取。等待者先登记再检查。通知在锁外发出，回调出错只写日志，不影响已提交的事实。
6. **输出完成等于 End 已发布。** 节点在 Task 启动前已接手通道，编码器属于 Sink，所以不再另记“编码器已退出”和“通道已移交”。
7. **节点释放不等响应。** 封读丢弃未确认的段，释放移除通道，只留下已确认前缀。在途响应自己持有发送位置和内存引用，写完或断开时归还。
8. **到达的读取就是访问。** 读取核对完进程和执行身份，就把请求到达的时刻写入节点的最近访问，不看这次得到什么答复。节点写者只在定时检查时读取它。

## 接受的妥协（诚实记录）

编码占用执行线程，会与同一 Worker 的其他算子竞争。一批输入的首行要等本段发布后才能读到，比逐行切段晚。

合并进队尾段的内容多复制一次。读者一直没来时，相邻两段加起来总是超过 1 MiB，段数最多约为理想值的两倍。

节点释放之后，进程里可能还有少量响应在发送。它们占用的内存仍记在原查询上，要看 `novarocks_root_ownership{resource="deliveries"}` 才能发现。

## 何时重新评估

若测量显示结果编码长期占满执行线程，先检查 Root 上游是否只有一个流，再评估在 Sink 前增加本地交换。若单次连接的往返时间成为瓶颈，评估更多并行预取，同时重新核对发送位置和重放次序。若结果格式允许多个 Driver 独立编码，重新评估单一写出器。
