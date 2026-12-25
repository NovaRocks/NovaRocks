---
id: ADR-0365
title: "Pace Exchange and Root input by retained bytes"
domain: [pipeline-execution, memory-governance]
status: active
supersedes: []
superseded-by: null
partially-superseded-by: [ADR-0393]
partially-superseded-by-scope:
  ADR-0393: "Rule 3 for Root: the driver encodes and publishes, and a tail segment nobody has read can still grow."
partially-supersedes:
  - {id: ADR-0159, link: "ADR-0159-driver-polled-connector-scan-streams.md", scope: "Scan handoff queue capacity. Preserve consumer closure and split ownership."}
  - {id: ADR-0162, link: "ADR-0162-in-memory-query-execution-boundary.md", scope: "Buffered and handoff exchange thresholds. Preserve the in-memory execution boundary."}
  - {id: ADR-0227, link: "ADR-0227-metadata-listing-and-task-transport-use-real-capacity-boundaries.md", scope: "Whole-Root and process result grants in rule 10. Preserve listing completeness and wire limits."}
  - {id: ADR-0277, link: "ADR-0277-third-party-encoding-buffers-use-transport-headroom.md", scope: "Per-Root wallet, fixed metadata and derived wallet-size arithmetic in rules 2 and 4. Preserve ownership of encoded responses."}
  - {id: ADR-0337, link: "ADR-0337-account-query-growth-before-allocation.md", scope: "Root metadata reservation in rule 4. Preserve query accounting, delivery positions and ACK order."}
  - {id: ADR-0342, link: "ADR-0342-base-resource-limits-on-public-inputs.md", scope: "Combined Worker Root metadata allowance only. Preserve independent public format limits."}
  - {id: ADR-0353, link: "ADR-0353-separate-worker-rpc-from-role-policy-and-execution.md", scope: "Root metadata prepayment in rule 4. Preserve real send positions and delivery custody."}
date: 2026-12-22
provenance:
  - "discussion: 2026-12-21 Worker buffer pressure, continuation and cumulative Root acknowledgements"
code-anchors:
  - "novarocks/execution/kernel/src/runtime/task/io/buffer_pressure.rs (BufferPressure, TaskInputWait)"
  - "novarocks/execution/kernel/src/exec/operators/local_exchange.rs (LocalExchange::need_input)"
  - "novarocks/execution/kernel/src/exec/operators/data_stream_sink.rs (input_admissible)"
  - "novarocks/execution/kernel/src/exec/pipeline/shape/fanout.rs (parent_admission)"
  - "novarocks/worker/src/root_result_channel.rs (RootResultChannel::publish, RootResultChannel::begin_read)"
  - "novarocks/execution/worker/src/root_result_writer.rs (RootSegmentWriter)"
  - "novarocks/query/statements/src/coordination/executor/relay.rs (ReadRetry, pump_data)"
---

## 问题

一次查询跨越多个队列时，各生产者何时能领取新输入？已经接手的工作由哪些事件唤醒？

## 背景与执行事实

同样行数的数据，定长列与长字符串可能相差几个数量级。队列扣减与存储释放也可能相隔很久。下游取走一批、本机交付一个结果段、远端接管一个 Unit，各自只结束对应的排队责任。引用仍可能由算子、重放记录或发送方持有。

| 边界 | 留存范围 | 解除条件 |
| --- | --- | --- |
| 本地交换、扫描交接、汇聚 | 同一队列各分区共享本次入队的批次留存估算 | 取走或撤回对应项 |
| 远端输出 | 按 ADR-0311 的输出分组累计尚未接管的留存 | 原接收方证实接管或原路由停止 |
| Worker Root | 各未确认数据段的向量容量之和 | 合法累计确认退队，或封读时撤回 |
| Task 内存 | 原查询下的实际分配及正在进行的增长 | 原池恢复可用并重新检查限制 |

Root 的数据段和协议终点按序号重读。发送方可以另有一份编码后的传输缓冲。队列容量、实际占用、读位置和传输缓冲需要分别观察。

## 考虑过的选项

- **按块、按生产者或固定段数限流。设计否决。** 计数简单，变长值和并行度却会改变同一配置下的排队规模。为整批、转换以及每个可能的发送预扣固定字节还会让小结果承担大结果的准入要求。
- **等待内存池恢复后再执行所有后续工作。设计否决。** 若内存由尚未送出的数据占用，暂停交付也会截断释放内存的路径。
- **以队列实际保留的数据决定下一次生产。采用。** 沿用 Trino 对本地交换和输出缓冲采用字节水位的做法。查询限额仍由原 Task 检查。一次已获准的生产可以越过水位。

## 裁决

1. **按队列判断新输入。** 本地交换及汇聚共享各自的一条水位，默认 128 MiB。远端各输出和每个 Root 分别使用所在 Worker 的输出水位，默认 32 MiB。两项默认值对应 Trino 的 `task.max-local-exchange-buffer-size` 和 `sink.max-buffer-size`。水位不随生产者数放大，达到即停，回落后重查。一个父输入会送往多条仍有需求的分支时，拉取前检查相关输出。
2. **续写与新输入分开。** 已接手的输入可以产生首段，后续段只等自身输出可写。限额、取消和失败继续生效。领取下一份输入同时受原 Task 的池限制。远端授信只决定可发送的原序号范围，接收方回忙仍须重试同一序号。
3. **先检查再发布。** 最终结果必须有明确用途。Root 由一个汇聚后的驱动交接输入。逐轮按需增长向量，正文上界取自协议。队列和数据分配完成后复查原查询限额，再一次提交数据和随附的 End。独立 End 无需等待数据退队。失败保留原首因，在通道锁外释放未提交对象。
4. **确认只退队一次。** 读取先占用一个真实发送位置，再应用累计确认。两个位置容纳上一份仍在发送的回复和一次并行预取。位置耗尽时推迟，确认不前移。确认生效后即使回复丢失，重试也沿用已接纳的前沿。封读后的迟到确认不能改变它。存储与发送位置各随最后一个实际持有者退出。第三方编码缓冲仍归传输服务，按实际帧和在途位置观察。
5. **回执驱动预取。** 目标数据尚未就绪且队列已达水位时立即答复未就绪。FE 在真实交付完成后才提高累计确认。未就绪请求已有新的消费进展时，FE 可提前重读同一目标。没有进展或遇到推迟时等到原重试时刻。等待可被取消，同时最多一个读取在途。

## 接受的妥协（诚实记录）

并发获准的生产者可能一起越过水位。向量的富余容量占用水位，共享存储在不同队列中的估算也可能重复。较小的水位会增加读写切换。水位无法预测查询峰值，查询仍可能在最后一次增长后失败。慢读者保留的实际引用由原作用域承担。

## 何时重新评估

若慢读负载下队列持续低于水位而实际内存峰值仍由输出主导，分开测量在建段、共享批次、传输副本和最后引用的寿命。若传输允许多个并行预取，重新评估发送位置与重放顺序。若新的分支能相互等待，先按实际依赖复核输出分组和释放路径。
