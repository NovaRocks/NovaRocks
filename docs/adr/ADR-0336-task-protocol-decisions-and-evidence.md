---
id: ADR-0336
title: "Assign task protocol decisions by observable commitment and verify them at the source"
domain: [distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
date: 2026-12-16
provenance:
  - "discussion: 2026-12-16 Task protocol ownership, failure handling and test scope"
code-anchors:
  - "novarocks/control-runtime/src/publication.rs (PublishedReply::take_once)"
  - "novarocks/worker/src/control_runtime/participation_host/requests.rs (publish_owner_failure)"
  - "novarocks/server/coordinator/src/rpc/transport/dispatch.rs (RpcSubmission)"
  - "novarocks/server/coordinator/src/task_execution/host/transport/settlement.rs (record_lifecycle_starts)"
  - "novarocks/coordination/logical-execution/src/establish.rs (stand_down_fact)"
  - "novarocks/server/coordinator/src/task_execution/host/failure_lifecycle.rs (FailureLifecycle::started_aborts)"
  - "novarocks/worker/src/control_runtime/participation_lifecycle.rs (ParticipationLifecycle::publish_execution_retired)"
  - "novarocks/worker/src/control_runtime/node_metrics.rs (PreparationUsage)"
---

## 问题

正常处理、失败接管和清理都可能影响同一个请求，谁有权决定结果，在哪一层能验证对接收者的承诺？

## 背景与执行事实

协议核心根据输入决定下一步，宿主执行动作并回报，持有原始记录的一方才能证明发生了什么。一个动作可以经过多个组件。判断职责时，先写明接收者能依赖的承诺，例如同一请求的答复一经提交就不能改写。

| 观察位置 | 能确认的事实 | 证据边界 |
|---|---|---|
| BE 的 `PublishedReply` | `take_once` 把已提交的槽变为 `Taken`，取值后仍保留提交事实 | 槽中无值也可能已经答复。提交不证明对端收到 |
| FE 的 `RpcSubmission` | 本地通道调用后登记提交 | 字节写出、BE 接管和安装各需另证 |
| FE 的 `FailureLifecycle` | `started_participations` 读取当时的登记，`started_aborts` 等原发送者交还登记权限后确定中止范围 | 两次观察之间仍可新增登记。发起中止不证明远端退出 |

失败报告回答的是报告时已知哪些参与，清理名单回答的是所有登记结束后应中止哪些参与。两者可以不同。BE 的 `publish_owner_failure` 与正常答复则受同一承诺约束。只有从未提交的槽才能补交 `OwnerFailed`。已提交未取时须保留原答复，取走后也不能再答一次。

## 考虑过的选项

- **把所有影响结果的判断搬进协议核心（设计否决）。** 入口看似统一，但失效的核心无法决定自身失效后的处置。将宿主持有的提交记录复制进核心，还会引入需要保持一致的第二份历史。
- **按承诺划分职责，按错误选择观察范围（采用）。** 局部测试可以保留真实决策者，只控制必要的输入。Trino 484 的 `TestHttpRemoteTask.testTaskStuckTerminatingIsFailedAfterTerminationTimeout` 让受控对端持续返回 `CANCELING`，验证协调端到期在本地判为失败。这个测试能发现调用方无限等待，未取得远端退出证明。
- **整节点确定性模拟（成本否决）。** 统一调度宿主、时钟和 I/O 能重放更多内部交错，但需要改造生产装配与并发边界，还要长期维护模拟环境和真实执行的一致性。目前先用局部和跨端回归验证具体风险。本条回答 [ADR-0211](ADR-0211-deterministic-control-runtime-and-task-ownership.md) 留下的模拟范围问题，保留其控制运行时与失败接管规则。

## 裁决

1. **同一承诺只有一处裁决。** 沿原操作身份追踪谁决定、谁执行、谁能证明。若两条路径能绕开原权威记录独立决定或改写同一承诺，即使读取时刻或输入不同，也要合并决定权。正常政策归协议核心，隔离失效后由获授权的失败路径接管。接管者保留已提交结果。迁移时保留行为约束，无需重建已经消失的交付步骤。生产结构的改动须有移除测试驱动后仍成立的理由。
2. **按原操作历史判断。** [ADR-0329](ADR-0329-start-each-logical-execution-at-most-once.md) 区分原身份重放、进程换代和客户端新提交。新提交成功不能覆盖原请求失败。按[发送事实](ADR-0331-name-sends-by-observed-facts.md)核对清理范围。正常路径的 `stand_down_fact` 只有在完整历史能排除参与已建立时，才可让手中的准入票据过期。重放确定未发，前次建立结果仍可能未知，此时须保留中止责任。核心失效后，宿主按 `record_lifecycle_starts` 的登记保守清理。准入请求也会登记，不能据此断言建立请求已提交。
3. **终态、协议责任退休、实际退出分别取证。** 原语句决定业务结果，协议按其约定的来源确认责任何时结束，实际工作由持有者证明退出。当前 BE 的 `publish_execution_retired` 要求执行作用域已经移除。超时、停止等待或分离本身都不能证明责任已退休、参与已收敛或工作已退出。迟到的清理结果不能改写既定终态。单个查询缺少退出证据时，不能据此认定共享状态损坏。
4. **自检按代价和受损范围分级。** 原步骤已定位对象的局部检查用于所有构建，额外遍历只在 `debug_assertions` 下执行。按键查树也要计入查找成本。按实际持有阶段核对资源，归还队列位置不证明作业退出，`PreparationUsage` 只作观测。普通局部失效在原作用域隔离。共享账本、共享裁决状态或其可信失败投影受损时，沿原监督路径停止进程。
5. **在能暴露错误的最小范围验证。** 先给出违反承诺的具体后果和独立预期。逐项证明新增自检能抓住目标错误。对交错回归和修正假绿的用例，临时引入错误，记录目标断言失败，撤回错误后核对同一场景通过。跨端测试先证明顺序可达和单侧对照的缺口，再用两端真实核心与实际编解码核对边界收发。改动共享并发原语的线性化点时，同步说明竞争结果并用 Loom 验证。
6. **故障命中与后续行为分别验证。** 真实进程的生命周期故障在 `native-adapter` 的协议边界注入。按 [ADR-0324](ADR-0324-separate-observation-markers-from-development-controls.md) 分开核对授权与事件交付。SQL 对本次指定的动作和目标逐项核验命中。System 预先声明必经目标、允许未命中的候选或命中次数，读取全部选择后逐项核验。仅有授权、正常日志或正确结果都不能证明故障发生。

如何分别观察命令交付、命令生效和真实进程上的故障命中，见[任务协议测试怎样选层](../guides/development/test-governance.md#任务协议测试怎样选层)。

现行分工沿用 [ADR-0161](ADR-0161-pure-local-programs-and-supervised-task-lifecycle.md) 的安装与生命周期、[ADR-0237](ADR-0237-pure-logical-execution-and-original-host-custody.md) 的纯决定与宿主职责。按 [ADR-0335](ADR-0335-admit-statements-once-and-release-on-consumption.md) 在语句级准入，普通发送等待实际队列时响应取消与原期限，保留[控制进展和观察连接隔离](ADR-0328-isolate-frontend-control-sends-and-observation-connections.md)。本地入口不可用与排队等待分别验证。

## 接受的妥协（诚实记录）

单核心测试看不到宿主的交接错误，单宿主测试也不能穷举线程交错或证明真实对端行为。逐例控制顺序会重复搭建一部分驱动。关闭 `debug_assertions` 后没有额外遍历，生产路径不能依赖它保证正确性。保留一次断言失败的证据会增加验证成本，收益是能辨别断言是否对目标错误敏感。故障是否实际发生仍须在当次运行独立确认。

## 何时重新评估

- 若局部测试持续漏掉主要宿主缺陷，先评估宿主级系统测试。若缺陷依赖宿主内部交错且 Loom 与真实进程复现成本均不合适，或生产宿主本就需要重构为单一写者，再评估整节点模拟。
- 若多个有独立价值的跨端场景重复维护相同驱动，再评估提取共用设施。若手列顺序漏掉实际缺陷，再评估按种子探索与重放。
