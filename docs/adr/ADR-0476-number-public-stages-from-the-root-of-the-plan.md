---
id: ADR-0476
title: "Number public stages from the root of the plan"
domain: [sql-compiler, distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0471
    scope: "Only the clause in decision 2 that makes the stage numbers of the first output execution equal to the fragment IDs. Keep the continued numbering of later output executions, the pipeline and operator numbers and the unchanged native identities."
    link: "ADR-0471-read-task-details-from-the-original-worker-and-split-diagnostic-periods.md"
related:
  - "ADR-0456-map-display-ids-once-per-distributed-plan.md"
  - "ADR-0432-serve-the-trino-web-ui-from-the-coordinator.md"
date: 2026-12-31
provenance:
  - "discussion: 2026-12-31, stage numbers in the Trino web UI and EXPLAIN"
  - "reference: Trino 484, commit e2d50bb733e193607c44be84ad80ce2430ba1d01, PlanFragmenter"
code-anchors:
  - "novarocks/sql/planner/src/explain/distributed_json/identity.rs (FragmentNumbers)"
  - "novarocks/query/statements/src/query_control/client_lifecycle/execution_info.rs (RefusedStages)"
  - "novarocks/query/statements/src/preparation/attempt_plan_facts.rs (numbers)"
  - "novarocks/query/statements/src/completion/profile.rs (PublicTask)"
---

## 问题

用户在网页、命令行进度、EXPLAIN 和错误信息里看到的阶段号由什么决定？它与片段号、内部阶段号是什么关系？

## 背景与执行事实

| 编号 | 由谁决定 | 用在哪里 |
|---|---|---|
| 片段号 | 规划器按生成片段的先后分配 | 计划包、调度、执行、日志标记 |
| 内部阶段号 | 调度时分配，用于 Task 身份 | FE 与 BE 之间的请求、日志、原生详情的 `nova.stageId` |
| 公开阶段号 | 完成后的计划形状 | 网页、SQL 进度、EXPLAIN、内存错误、原生详情的 `stageId` |

片段号反映的是规划器的工作次序。需要全局排序或 LIMIT 时，合并结果的片段最后才加上去，号码反而最大。

原版网页把 0 当作根阶段，ORIGIN 按钮固定回到 0。Trino 484 的 `PlanFragmenter` 从根开始深度优先编号，所以这个假设在 Trino 中成立。

## 考虑过的选项

- **重排片段号，让根片段成为 0。成本否决。** 全部位置只剩一套号。但片段号已写进冻结的计划包、调度次序和日志，改动会波及整条执行链，换来的只是显示。
- **只在网页接口里换号。设计否决。** 改动最小。但网页、SQL 进度、EXPLAIN 和错误信息会各说各的号，用户无法对照。
- **调度时按根优先分配内部阶段号，再直接公开。设计否决。** EXPLAIN 不调度，得不到这个号。没有结果的辅助执行也占用内部号，公开号会出现空洞。
- **按计划形状另编一套公开号。采纳。** 与 Trino 的次序相同，执行链不变。代价是看日志时要换算一次。

## 裁决

1. **公开号只看计划形状。** 交付结果的片段是 0。没有结果端口时，取唯一不向其他片段发送的片段。随后从根节点按输入次序往下走，首次遇到一个来源片段就取下一个号，并立即进入该片段。号码从 0 连续到片段数减 1，同一份计划总是得到同一套号。
2. **一个片段只有一个号。** 两处使用同一个公共表表达式时，第二处沿用第一次得到的号。节点的展示编号按 [ADR-0456](ADR-0456-map-display-ids-once-per-distributed-plan.md) 另计，两种编号共用同一份展示映射。
3. **只算一次，对外位置都从这里取号。** 编码计划时算出号表，随计划交给执行登记。EXPLAIN 文本、EXPLAIN JSON、EXPLAIN ANALYZE 的 Task 名、网页和 SQL 进度都从号表或登记结果取号，不从片段号或内部阶段号推算。
4. **多次输出执行接着编。** 登记时加上这条语句已用过的起始号。OPTIMIZE 第一组是 0 到 2 时，第二组的根是 3。规则沿用 [ADR-0471](ADR-0471-read-task-details-from-the-original-worker-and-split-diagnostic-periods.md) 裁决 2 的其余部分。
5. **号码不依赖可选的诊断。** FE 没有内存保存执行图时，语句仍留下内部阶段号到公开号的对应，内存超限照常指出是哪个阶段。
6. **对用户说公开号，对开发者说内部号。** 用户能看到的错误使用公开号，或者不提片段。日志、内部契约错误和跨进程请求保留内部号。需要对照时，从原生详情的 `stageId` 与 `nova.stageId` 换算，测试也这样做。

## 接受的妥协（诚实记录）

多了一层对应关系。看到网页的阶段 2 之后，要先读原生详情，才能到 Worker 日志里找到它。重排片段号可以去掉这一层，没有这样做是因为改动成本，不是因为两套号更好。

计划形状一变，号码就跟着变。同一条 SQL 在统计信息更新前后，阶段 2 可能是不同的工作。

按旧号取值的脚本需要修改。首次正式发布前不保留旧号。

## 何时重新评估

- 若规划器改为从根开始生成片段，或片段号因其他原因重排，应直接公开片段号，去掉这层映射。
- 若需要在计划变化后仍能追踪同一阶段，应另行设计由内容决定的标识，不改变这里的编号。
- 若排查问题时经常需要换算，可在日志中同时写出公开号，不改变内部身份。
