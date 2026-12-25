---
id: ADR-0392
title: "Wait for workers before planning and own each execution from acceptance"
domain: [distributed-query-lifecycle, runtime-role]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0370
    scope: "Only two arrangements. The statement supervisor no longer prepares an execution, and shutdown stops acceptance instead of installation. Keep one writer, receive order, takeover and effective deadlines."
    link: "ADR-0370-run-each-logical-execution-with-one-writer.md"
related:
  - "ADR-0390-guard-deep-expressions-by-stack-growth-and-planning-time.md"
  - "ADR-0310-workers-register-addresses-and-coordinators-pull-membership.md"
  - "ADR-0329-start-each-logical-execution-at-most-once.md"
  - "ADR-0335-admit-statements-once-and-release-on-consumption.md"
  - "ADR-0355-supervise-role-coordination-separately-from-query-execution.md"
date: 2026-12-25
provenance:
  - "discussion: 2026-12-24 worker wait position, acceptance and placement"
  - "reference: Trino LocalDispatchQuery, ClusterSizeMonitor, SqlQueryExecution and UniformNodeSelector"
  - "reference: RisingWave 1853d73335, src/frontend/src/scheduler/distributed/stage.rs"
code-anchors:
  - "novarocks/query/statements/src/statement_workers.rs (StatementWorkers::ready, StatementWorkers::current)"
  - "novarocks/server/coordinator/src/query/statement_computation.rs (StatementComputation)"
  - "novarocks/query/statements/src/coordination/execution_task.rs (run)"
  - "novarocks/server/coordinator/src/query_execution/backend_execution_adapter.rs"
  - "novarocks/server/coordinator/src/coordination/running.rs (Running::stop_accepting)"
---

## 问题

语句什么时候等待 Worker 上线，等到后由谁负责把计划放到 Worker 上，中途取消或失败时谁来收尾？

## 背景与执行事实

集群重启时，FE 往往先于 BE 可用。这时提交的语句要么等一会儿，要么立即失败。优化器还要用 Worker 台数估算广播和分区的代价，所以等待的位置会影响计划。

语句的一次分布式计算要经过四步。

| 步骤 | 做什么 |
|---|---|
| 受理 | 语句交出冻结的请求、取消来源和结果接收方 |
| 放置 | 取一份 Worker 快照，为各片段选 Worker，绑定 Task 与进程身份 |
| 安装 | 登记到注册表，启动写者 |
| 运行与收尾 | 写者推进执行，监督层在失效后关闭节点，见 [ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md) |

放置是纯计算，但大计划会占用较长时间，不能放在协调线程上。

## 考虑过的选项

- **分析之后、规划之前等待。采纳。** 与 Trino 的次序相同。拼错的表名立即报错，优化器看到的是等到后的真实台数，等待也不计入规划时间。
- **只在放置之前等待。设计否决。** 只需改一处，但没有 Worker 时优化器只能按猜测的台数估算，规划时间也会包含等待。
- **在分析之前等待。设计否决。** 没有 Worker 时，写错的语句也要等满时长才报错。
- **每类语句各自接入等待，没有共用入口。设计否决。** 新增一类语句时容易漏接，漏掉的语句在没有 Worker 时会直接失败。
- **没有 Worker 就立即失败。设计否决。** RisingWave 这样做。从 Trino 迁来的用户会依赖等待，不想等的部署可以把最长等待设为 `0s`。
- **放置时发现没有 Worker 再等一次。设计否决。** 等到之后又全部离开的窗口很短，Trino 此时也直接失败。

## 裁决

1. **一条语句最多等待一次 Worker，且早于第一次外部写入。** 规划要用台数的语句，以及第一段计算之前就要写外部数据的语句，在绑定和权限检查之后、规划之前等待。其余需要计算的语句由共同的计算启动入口等待。等待对象是这个入口的必填输入，新增一类语句时不会漏掉。
2. **等待不计入规划时间，也不持有锁。** 规划时限从等待结束后起算。等待对象先订阅成员变化再读台数，不设轮询。取消、语句期限和停机可以随时结束等待。
3. **不需要 Worker 的语句不等。** 例如普通 EXPLAIN、只改元数据的语句和会话命令。查询只引用系统表、`information_schema` 或 Iceberg 元数据表，或者没有引用表时，只要求 1 台。
4. **优化器的台数是每次规划的显式输入。** 需要计算的语句用等到的台数，普通 EXPLAIN 用当前台数。会话属性 `cost_estimation_worker_count` 优先。
5. **每段逻辑执行从受理起由自己的任务负责。** 放置、安装、写者和收尾都在同一个任务里进行。受理时就登记到 FE 的运行表，停机的第一步是停止受理。
6. **放置与全部绑定是一个同步作业。** 作业在 `DispatchExecutor` 上运行，只使用启动时取的一份快照。之后的成员变化不影响这次放置，已换代的进程在发送时按原规则失败。
7. **放置中断后不等作业。** 语句取消时，执行任务立即报告结束。作业在自己的线程上做完或停下，并释放手里的材料。作业 panic 只让本段执行失败。放置完成前没有向任何 Worker 发送过请求，所以不需要远端清理。
8. **两种错误分开报告。** 等不到足够的 Worker 时报 `GENERIC_INSUFFICIENT_RESOURCES`。等到之后、放置时又没有 Worker 时报 `NO_NODES_AVAILABLE`。

本条替代 [ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md) 的两处安排：由语句监督服务负责准备，以及停机先停止安装。单写者、接收次序、失效接续和有效期限不变。规划时限的计算方法见 [ADR-0390](ADR-0390-guard-deep-expressions-by-stack-growth-and-planning-time.md)。

## 接受的妥协（诚实记录）

- 等待的语句一直占着执行许可。许多语句同时等待时，不需要 Worker 的语句也可能排队。
- 默认只要求 1 台。集群刚启动时，先到的语句可能按 1 台估算，随后却放到更多 Worker 上。需要时调高 `query-manager.required-workers`。
- 等到之后 Worker 又全部离开，语句直接失败，要由用户重新提交。
- ANALYZE 和 OPTIMIZE 先做完 FE 内的准备才等待，比 Trino 稍晚，结果相同。
- 取消后，已经开始的放置作业仍会占用一个线程，直到下一个检查点。

## 何时重新评估

- 等待的语句长期占满许可，影响不需要 Worker 的语句时，复核等待与准入的先后次序。
- 刚启动的集群上，按 1 台估算造成实测的坏计划时，考虑调整默认台数。
- 放置本身需要等待外部事件时，复核它是否还能是一个同步作业。
