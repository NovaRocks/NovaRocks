---
id: ADR-0391
title: "Derive runtime filter completion from join distribution"
domain: [runtime-filter]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0371
    scope: "Rule 1 coverage and progress checks, and the reduction, lifecycle and equality witnesses in rule 3. Central numbering, local endpoints and independent local validation remain active."
    link: "ADR-0371-bind-runtime-filters-on-fragment-endpoints.md"
  - id: ADR-0044
    scope: "Coverage witnesses as participant state. Backend ownership of the participant lifecycle remains active."
    link: "ADR-0044-backend-runtime-filter-participant-domain.md"
  - id: ADR-0043
    scope: "FinalDomain as an exchanged value. The Execution-owned evaluators and the artifact query boundary remain active."
    link: "ADR-0043-runtime-filter-artifact-query-and-evaluator-boundary.md"
  - id: ADR-0027
    scope: "Coverage and progress as planned facts. SQL-owned placement, activation and wait proofs remain active."
    link: "ADR-0027-sql-runtime-filter-planning-ownership.md"
partially-superseded-by:
  - id: ADR-0421
    scope: "Rules 1 and 5 for ordinary Join collection capabilities and coverage units only. Distribution still decides which inputs are necessary."
    link: "ADR-0421-collect-join-membership-by-task.md"
  - id: ADR-0415
    scope: "Rule 3 only for broadcast membership feedback to the coordinator. Backend artifact routing, coverage and wait eligibility remain active."
    link: "ADR-0415-deliver-runtime-filter-feedback-by-original-task.md"
date: 2026-12-24
provenance:
  - "discussion: 2026-12-18 至 2026-12-24 运行时过滤器完成条件与重复声明"
code-anchors:
  - "novarocks/execution/physical-plan/src/plan.rs (RuntimeFilter)"
  - "novarocks/server/coordinator/src/query_execution/attempt_runtime_filter_facts.rs (producer_wait)"
  - "novarocks/server/coordinator/src/runtime_filter/compiler.rs (build_roles, feedback_publishers)"
  - "novarocks/execution/worker/src/runtime_filter/domain/session.rs (close_partition, abandon)"
  - "novarocks/execution/worker/src/runtime_filter/domain/reduction_state.rs (StreamReplay)"
---

## 问题

多个 Task 一起构造一个运行时过滤器。消费者怎样知道收到的内容已经完整，可以用来丢弃行？

## 背景与执行事实

键集合少一个值，扫描就会丢掉本该匹配的行。漏掉过滤器只会变慢，所以拿不准时必须放弃过滤。
以键 7 和 19 为例，构建侧有两个 Task。

| Join 分布 | 每个 Task 看到的键 | 完整集合来自 |
|---|---|---|
| 广播 | 7 和 19 | 任意一个 Task |
| 分区、同位、单实例 | 各看到一部分，例如 7 或 19 | 全部 Task 的并集 |

构建侧是否有行、内容需求和聚合 TopN 的上界都不是副本，也要等全部 Task。
一个 Task 可以分多批发送键，关闭分区时给出批数。关闭通知先到，不代表前面的批次都已收到。

## 考虑过的选项

- **设计否决**。计划携带可任意嵌套的“全部”与“任一”条件树，Worker 逐次求值。
  实际只有上表两种形状，都能从 Join 分布得出。树还需要自己的节点额度、深度额度、环检查和生产者见证。
- **设计否决**。计划另外声明归约方式、贡献种类、完成方式和生命周期。
  它们都由比较域决定，重复声明只增加互相矛盾的可能。
- **成本否决**。由 Worker 查看 Join 分布后自行判断。Worker 只看到自己的片段，跨片段的生产者不在其中。
- **采用**。FE 从 Join 分布推导一次，变成路由和 Task 清单。Worker 只核对清单与批次。
  Trino 的动态过滤也按 Join 分布决定等一个还是全部构建 Task，计划中没有条件表达式。

## 裁决

1. **等待方式由 Join 分布推导。** 只有广播构建可以采用任意一个完整副本，其余情况等全部生产 Task。
   FE 穷举 `JoinDistribution`，新增分布时由编译器要求作者作出选择。计划、线路格式和 Worker 都不携带等待方式。
2. **每个过滤器只有一个生产者。** 计划用单个字段表示。Join 键生产者直接写键序号，
   同一 Join 的探测端从本片段的生产者读取它。只含消费端的片段没有生产者。
3. **谁发送完整结果，谁向 FE 反馈。** 有汇聚方时由汇聚方反馈，直送时由各直送方反馈。
   反馈发布者从路由得出，不再查看等待方式。
4. **比较域决定怎样合并和更新。** 成员集合取并集并发布一次，有序边界收紧并可多次更新。
   计划不重复声明归约、贡献种类、完成方式和生命周期。
5. **成员集合只在批次到齐时发布。** 关闭分区时，已接受批数必须等于声明的批数。
   缺批或生产失败时放弃过滤器，查询继续。只有汇聚方把放弃通知发给远端，
   因为一个广播副本失败时，另一个副本仍可能送来完整结果。

## 接受的妥协（诚实记录）

一个消费者若要同时依赖两个生产者，需要两个过滤器，不能写成一个组合条件。
FE 与 Worker 对完整性的约定落在路由和 Task 清单上，Worker 无法独立发现 FE 把分区 Join 当成广播。
这类错误由 FE 的对照测试和多 BE 的结果测试发现。
有序边界不核对批数，因为每个已收到的边界单独成立，缺少后续更新只会少过滤。

## 何时重新评估

- 出现既不是完整副本、也不需要全部 Task 的 Join 分布，例如只复制热点键的混合分布。
- 一个过滤器需要合并多个 Join 的构建侧，并且测量表明拆成多个过滤器不够用。
- 新的比较域需要不同于并集或收紧边界的合并方式。
