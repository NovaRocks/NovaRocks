---
id: ADR-0328
title: "Start each logical execution at most once"
domain: [distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0161
    scope: "Rule 9 allows replacing an invisible execution. Sealing, operation replay and convergence remain active."
    link: "ADR-0161-pure-local-programs-and-supervised-task-lifecycle.md"
  - id: ADR-0198
    scope: "Only the automatic recovery policy, replacement resources and handoff between attempts. Readiness, publication and cumulative effects remain active."
    link: "ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md"
  - id: ADR-0237
    scope: "Only decisions and host custody for replacing an attempt. Pure decisions, original custody and cleanup remain active."
    link: "ADR-0237-pure-logical-execution-and-original-host-custody.md"
  - id: ADR-0278
    scope: "Rule 6 permits rescheduling a failed step within the same statement on temporary shortages. Explicit recovery still verifies the original Pending record."
    link: "ADR-0278-mv-maintains-visible-tuples-and-replays-verification.md"
  - id: ADR-0310
    scope: "Only the cluster diagnostics schema version changes from 5 to 6. Worker identity, registration and placement remain active."
    link: "ADR-0310-workers-register-addresses-and-coordinators-pull-membership.md"
date: 2026-12-14
provenance:
  - "discussion: 2026-12-14 logical execution failure and resubmission"
code-anchors:
  - "novarocks/coordination/logical-execution/src/core.rs (LogicalExecutionCore)"
  - "novarocks/query/statements/src/api/backend.rs (PreparationPhase)"
  - "novarocks/server/coordinator/src/query/mv_action.rs (CommandSteps)"
---

## 问题

一次 SQL 提交中，分布式计算失败后，谁可以重新发起计算，哪些操作仍然可以重放？

## 背景与执行事实

一条语句可以依次执行多段计算。聚合物化视图（MV）的刷新会核验前段、写私有状态，再发布可见结果。即使最后一步失败，私有状态也可能已经提交。判断一次重发是否合法，先确定它保留了什么身份。

| 操作 | 依据与责任 |
| --- | --- |
| 启动逻辑执行 | Query Application 的监督者生成内部 `QueryId`，初始 `AttemptId` 为 1。两者组成 `QueryExecutionId`。纯核心 `LogicalExecutionCore` 只持有该轮。 |
| 重发或恢复观察 | 同一进程上的创建和更新按原身份与冻结内容重发。状态订阅从原来源的修订继续，结果页按原 token 重取。丢失回执不能证明工作未发生。 |
| 计算交付与发布 | Ready 表示可交给领域核验。发布方结合已完成的步骤、实际提交和未知结果决定语句结论。宿主继续处理原资源和未决责任。 |
| 显式新提交 | 新语句重新取得输入和合格节点，快照可能改变。MV 的 Pending 记录跨提交保留原来的核验义务。 |

## 考虑过的选项

- **只把重启次数设为零（成本否决）。** 可以保留将来开启透明恢复的机会，但每次改动准入、结果交付和清理，仍要维护两轮共存时的资源与可见性规则。当前没有足以抵偿这部分成本的可用性需求。
- **移除后继轮次并保留原协议（采纳）。** Trino 的 `QueryManagerConfig` 默认选择 `NONE`，`PipelinedQueryScheduler` 仅在 `QUERY` 策略下重试整轮，`TaskId` 保留轮次。沿用默认行为可以独立演进执行策略和通信协议。代价是客户端要处理更多失败。
- **失败后在同一句内分配新身份重做（设计否决）。** 这能掩盖部分短缺，但绕过了原计算的单次启动限制，还会让多步语句中已有的效果难以核对。
- **同时删掉线路上的轮次并合并两个控制核心（待评估）。** 可以减少类型，但会同时影响在途消息的身份校验、协议兼容和执行职责。

## 裁决

1. **单次启动。** 准备可以在派发前失败。`LogicalBackendSession` 的准备状态只从 Fresh 推进到 Issued 和 Dispatched。无论是否已经交付结果、是否有其他合格节点，都不重新启动失败的计算。进程换代证据仅供原责任处置和后续放置使用。
2. **原操作重放。** 创建、更新、状态订阅和结果交付各按自己的协议继续。保留原错误类别、终页与原停止清理路径。已固定的成功结论也不因后续清理失败而改写。
3. **成功才推进下一步。** 普通刷新与严格恢复共用 `CommandSteps`。容量、进程资源或 Connector 短缺一旦导致步骤失败，原语句就报告失败。已经发生的效果逐项保留，提交未知由原发布方核验，禁止盲目重提写入。
4. **持久义务跨提交。** 显式提交的新刷新读取原 Pending，按原目标基准、绑定、源窗口和预算核验当前证据。原工作退出不清除 Pending，证据不足仍拒绝恢复。
5. **删除无主资源。** 移除换轮预留、旧轮配额与计数。两套历史配置拼写都明确拒绝。`/novarocks/v1/cluster` 使用 schema 6，删除 `workload.governance.old_attempts`。workers 仍用 schema 4，登记与进程身份条件不变。

## 接受的妥协（诚实记录）

即使尚未返回第一行、剩余节点足够且期限宽裕，读请求也可能直接失败。暂时短缺可使刷新需要人工或调度方重新提交。新提交没有跨请求去重保证。保留轮次字段也意味着协议仍需携带和核对这一身份。

## 何时重新评估

- 当真实负载中可恢复的失败及重提代价使服务目标无法满足时，对照显式重提与透明恢复的成功率和资源成本，重新决定是否引入可选策略。
- 当协议换版或控制核心调整能独立验证进程围栏、重放和退出责任时，再评估移除线路轮次和合并核心的收益。
