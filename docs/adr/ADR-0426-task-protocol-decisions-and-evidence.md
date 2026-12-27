---
id: ADR-0426
title: "Assign each task protocol decision to one owner and test its observable consequences"
domain: [distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
date: 2026-12-27
provenance:
  - "PR: https://github.com/NovaRocks/NovaRocks/pull/1485"
  - "discussion: 2026-11-20 Task protocol ownership and deterministic testing"
  - "discussion: 2026-12-27 Evidence after the single-writer transition"
code-anchors:
  - "novarocks/coordination/worker/src/coordination/reply.rs (ReplySlot::commit)"
  - "novarocks/coordination/worker/src/coordination/supervision.rs (reject_waiters)"
  - "novarocks/coordination/host/src/send/job.rs (SendJob::new)"
  - "novarocks/coordination/host/src/send/report.rs (SendState::settle)"
  - "novarocks/coordination/host/src/closing/roster.rs (ClosingRoster::transfer)"
  - "novarocks/coordination/host/src/closing/record.rs (CloseRecord::settle)"
  - "novarocks/coordination/attempt/src/core/sends.rs (receive_header)"
  - "novarocks/coordination/attempt/src/remote_task.rs (adopt_status)"
  - "novarocks/coordination/worker/src/coordination/preparation.rs (pending_rollback)"
  - "tests/cluster-harness/src/native_fault.rs (NativeFaultWindow::finish)"
---

## 问题

正常写者、重试和失效接管都可能处理同一个 Task 请求，谁能确定答复，在哪里可以验证接收者得到的保证？

## 背景与执行事实

一次 RPC 可以携带多个操作，一个操作也可能发送多次。要判断重试时能省略哪一项，先看发送者已经取得了什么证据。

例如，Worker 接管 T1 后，包含节点创建头、T1 和 T2 的首批应答整体丢失。FE 尚未确认创建头，该节点的状态订阅还没启动。两个 Task 仍有需求且结果未知时，FE 在原期限内满足重试条件，就沿用原操作重放创建头和两项创建。若创建头早已确认，丢失的是后续批次的应答，FE 可能在下次发送前通过订阅收到 T1 的合法状态。采纳该状态就能确认 T1 归属，停止重发它的创建。此时仍待创建的 T2 才需要重发。T1 是否已经安装另看安装事实。

| 要回答的问题 | 持有原始事实的位置 | 可以据此决定什么 |
|---|---|---|
| Worker 写者失效后还能补交失败吗 | [原回复槽](../../novarocks/coordination/worker/src/coordination/reply.rs)由写者和[监督者](../../novarocks/coordination/worker/src/coordination/supervision.rs)共用 | 只有 `Waiting` 允许提交。`Committed` 保留原答复。`Taken` 也可能来自等候方放弃，不能再填入答复，也不能据此证明对方读过它。 |
| FE 知道哪些 Task 已经接管 | [创建头应答](../../novarocks/coordination/attempt/src/core/sends.rs)决定何时激活节点订阅，[RemoteTask](../../novarocks/coordination/attempt/src/remote_task.rs)逐项接纳状态 | 节点建立、单个 Task 被接管、安装完成分别判断。收到某一项的状态不能替另一项确认。 |
| 写者失效时哪些节点仍须关闭 | [发送作业](../../novarocks/coordination/host/src/send/job.rs)交出前登记创建头派发和关闭选择，[原清单](../../novarocks/coordination/host/src/closing/roster.rs)保留关闭记录 | 接管时，已派发创建头且未选关闭的节点进入中止清单。已选但未确认的操作按原选择接续。已确认的无需再交接。派发登记本身不能证明网络送达。 |
| 某次关闭回报是否按时 | [关闭记录](../../novarocks/coordination/host/src/closing/record.rs)按发送代次登记本地交付时间，[宿主](../../novarocks/coordination/host/src/send/report.rs)收取原操作的回报 | 结算时按已生效的较早期限核对。迟到回报可以结束这次发送，不能提供按时确认。 |

## 考虑过的选项

- **把所有影响结果的判断集中到纯核心（设计否决）。** 正常推进的入口容易查找，但写者失效后仍需有人依据原记录接管。把宿主的交付、资源和作业状态再复制一份，反而会出现两处能改写同一结果的记录。
- **沿接收者能依赖的保证划分职责（采用）。** 谁保管决定所需的事实，就从那里验证后果。只需控制回复时，可以让真实调用者面对受控对端。Trino 的 `TestHttpRemoteTask.testTaskStuckTerminatingIsFailedAfterTerminationTimeout` 让对端持续报告正在取消，观察调用者能否结束等待。这个测试的结论止于调用者。
- **整节点确定性模拟（成本否决）。** 统一控制时钟、线程调度和 I/O 可以重放更多交错。为此改造生产装配并长期保持两套环境一致，成本高于当前已知问题所需的局部验证。

## 裁决

1. **同一承诺只有一处裁决。** 先说明接收者能依赖什么，再沿原操作找决定者、执行者和证据。两条路径若能绕过原记录独立改写同一结果，就收归决定权。已共用原记录时保留直接调用关系。FE 的[执行写者](ADR-0370-run-each-logical-execution-with-one-writer.md)和 [Worker 的节点写者](ADR-0378-run-worker-node-executions-with-one-writer.md)各自在原边界内推进，监督者只接续未完成的责任。
2. **重试保留原操作历史。** 按[实际观察到的发送事实](ADR-0331-name-sends-by-observed-facts.md)逐项解释回报。一次重试确定未发，不能排除前次未知的发送已生效。保留[原关闭选择和期限](ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md)。[重放原操作](ADR-0329-start-each-logical-execution-at-most-once.md)不会重新启动失败的逻辑执行。后续新提交的成功不能覆盖原失败。
3. **终态、关闭和实际退出分别取证。** 业务结论由原决定者给出。要断言 Worker 已确认关闭，须有原操作的有效回执。FE 确证原进程已被替换或节点执行从未建立时，也可以结束跟踪。实际退出由作业的持有者证明。停止等待或移交清理都不证明作业已经退出，迟到的清理结果不能改写既定业务结论。资源随实际占用分阶段归还。例如[准备队列](../../novarocks/coordination/worker/src/coordination/preparation.rs)把安装失败的输入交给回滚作业后，准备线程可继续处理下一项。原输入的保留字节要等回滚对象释放才扣除。
4. **在产生错误的地方检查。** 保留外部输入检查和当前动作所需的约束。发现违反契约时保留原因并沿原失败路径处理。局部写者失效限制在原作用域，共享监督本身损坏沿进程停止路径处理。新增检查要能指出现有保护会漏掉的具体错误，不能为了测试在生产路径重建另一份状态。
5. **选择能区分对错的最小范围。** 独立写出错误会改变的可观察结果。单侧对照无法识别、且生产顺序确实可达时，再连接两端的真实决定与编解码。改动并发交接的线性化点时写明竞争双方的结果，用 Loom 验证适用的交错。对交错回归和修复假绿的用例，保留目标断言因相应错误而失败、撤回错误后通过的证据。
6. **故障命中和后续效果分别验证。** 需要真实进程证据时，沿[开发控制与观测的分工](ADR-0324-separate-observation-markers-from-development-controls.md)核对原执行、目标和动作。授权、清理放行和正确的查询结果都不能单独证明动作发生。重放到达 RPC 入口与分片是否重复入队也由不同位置证明。具体判据见[任务协议测试怎样选层](../guides/zh/developer-guide/testing/test-governance.md#任务协议测试怎样选层)。

## 接受的妥协（诚实记录）

局部测试能固定回报顺序，却可能漏掉宿主内部的调度竞争。多条局部回归分别符合预期，也不能拼出某次真实运行的完整先后关系。逐例安排输入会重复一部分工作。接受这些成本，让生产结构只承担独立于测试的职责。

## 何时重新评估

- 若多次真实故障都来自宿主内部交错，先评估宿主级回归。受控对端、Loom 和真实进程仍难以复现时，再比较整节点模拟的改造成本和可检出的错误。
- 若多个有独立价值的跨端用例反复维护同一套驱动，再抽取共用部分。若手写顺序反复漏掉实际缺陷，再评估按种子探索和重放。
