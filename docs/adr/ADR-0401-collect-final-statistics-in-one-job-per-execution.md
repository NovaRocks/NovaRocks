---
id: ADR-0401
title: "Collect final statistics in one job per execution"
domain: [distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0471
    scope: "Only the clause in decision 3 that gives query details one more try within the deadline of a single read. Keep the wait and cancellation of EXPLAIN ANALYZE, the failures that are never retried and the shared cleanup deadline in decision 4."
    link: "ADR-0471-read-task-details-from-the-original-worker-and-split-diagnostic-periods.md"
partially-supersedes:
  - id: ADR-0312
    scope: "Only the clause in decision 2 that bounds the EXPLAIN ANALYZE cut by the diagnostic window. Keep one logical read per Task and stop version, shared by query details and EXPLAIN ANALYZE."
    link: "ADR-0312-observe-query-details-from-the-original-statement.md"
  - id: ADR-0350
    scope: "Only the diagnostic window and the single send of GetFinalNodeExecutionInfo in decision 6. Keep when a node can be read, the shared contribution and independent delivery."
    link: "ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md"
related:
  - "ADR-0360-own-rpc-dials-in-the-pool-and-clean-up-dispatched-nodes.md"
  - "ADR-0370-run-each-logical-execution-with-one-writer.md"
  - "ADR-0383-keep-status-subscriptions-on-fixed-connections.md"
date: 2026-12-25
provenance:
  - "discussion: 2026-12-24 final observation and diagnostic collection"
  - "PR: https://github.com/NovaRocks/NovaRocks/pull/1615"
  - "reference: Trino 2162c006a717, Impala d757d3dfe5, Databend 38d782fa13"
code-anchors:
  - "novarocks/server/coordinator/src/task_execution/diagnostics/collector.rs (Collector)"
  - "novarocks/coordination/attempt/src/core/observations.rs (Core::drive_observation, Core::expire_observation)"
  - "novarocks/server/coordinator/src/coordination/writer/exits.rs (Writer::schedule_release)"
  - "novarocks/server/coordinator/src/query/explain_action.rs (SnapshotWait)"
  - "novarocks/rpc/coordinator/src/reads.rs (FinalReadError)"
---

## 问题

查询停止后，谁去各台 Worker 取最终统计？统计取不到时，查询结果、EXPLAIN ANALYZE 和资源释放各要等多久？

## 背景与执行事实

Worker 在 Task 实际停止时冻结一份算子统计，键是 Task 身份加停止版本。节点执行封闭后，它的运行时过滤贡献也冻结成一份。FE 用短读取回这些内容，重读得到的仍是同一份。

| 事实 | 谁决定 | 谁使用 |
|---|---|---|
| Task 已停止，附停止版本 | attempt 核心核对并去重 | 语句计数，随后是收集作业 |
| 节点可读、不可读或从未建立 | attempt 核心，每个节点只选一次 | 收集作业 |
| 计算已就绪，附清理期限 | 逻辑核心，由写者登记 | 收集作业，仅用于 EXPLAIN ANALYZE |
| 读到了什么、缺失的原因 | 收集作业 | 查询详情、EXPLAIN 快照 |

两个核心的决定没有一项依赖统计内容。查询详情接受算子统计之前，要求同一次停止的计数已经写入，所以写者先写计数，再转交停止事实。

有的 Task 可能永远不报告停止。成功查询的终页等计数，EXPLAIN ANALYZE 的输出又等快照，快照等同一批计数。没有一个共同的最后时刻，它们会一直互相等待。

## 考虑过的选项

- **由核心安排读取，把串行改成并发。设计否决。** 改动最小。但内容在宿主，决定在核心，两边要靠引用表对照，迟到的结果还要专门丢弃。写者失效时，没拼完的快照全部丢失。
- **Worker 把统计随状态流或节点信息推回来。成本否决。** 省去读取。代价是每条状态流都携带大小不定的内容，没有人看的查询也要付出。
- **每个 Task 登记一个作业。设计否决。** 写者要为每次读取处理一次退出，还要自己拼装结果，诊断状态又回到写者身上。
- **每段执行一个收集作业。采纳。** Trino 在 Task 结束后为每个 Task 独立取回最终 TaskInfo，与调度分离。Databend 为每个对端启动独立任务接收统计，但接收出错会终止查询，这一点不采用。
- **保留固定 5 秒的诊断窗口。设计否决。** 它没有测量依据，几秒的抖动就会换来残缺的计划。
- **完全不设期限。设计否决。** Trino 的 EXPLAIN ANALYZE 自己没有期限，靠取最终信息的重试上限结束，默认 1 分钟。这里没有那样的上限就会死等。
- **所有查询都重试到清理期限。成本否决。** 普通查询的详情多半没有人看，却要多占最长一分钟资源。
- **EXPLAIN ANALYZE 直接从查询详情取统计。设计否决。** 少维护一份快照。但查询详情受留存额度限制，也不含动态过滤和 Split 的统计。

## 裁决

1. **核心只说什么可读，收集作业负责读。** 每段执行最多一个收集作业，只在查询详情、EXPLAIN ANALYZE 或开发构建的汇总有需求时启动。attempt 核心交出停止、节点可读和不可读，并决定观察何时关闭，它不知道读取的结果。收到事实就读，各次读取互不等待。读取的内容、重试和缺失原因只由收集作业保管。
2. **诊断失败不改变执行结论。** 读取失败、写入详情失败和收集作业自身的 panic 都只造成统计缺失，不让查询失败，也不触发监督接管。激活返回失败同样是正常结束，由写者自己收尾。释放执行资源的唯一入口负责收口：还没有结论的 Task 从此显示为缺失。
3. **EXPLAIN ANALYZE 等到统计齐全，最迟到远端清理期限。** 没得到回答就退避重试，Worker 明确回答没有、身份不符或内容解不开时不重试。只有查询详情需要时，在单次读取的期限内再试一次。等待可以被取消或语句时限打断，并立即返回。
4. **清理期限是所有观察共同的终点。** 到了这一刻，核心对每段执行都放弃未到的计数，把没有结论的节点交为不可读，然后关闭观察。这件事只做一次，与成败和有没有快照无关。新增等待最终事实的消费者时，使用同一个期限，不另设窗口。

## 接受的妥协（诚实记录）

- 有很多 Task 的查询会在停止时集中发出读取。它们与动态过滤的拉取共用每台 Worker 的一条短读连接，后者的期限只有 500 毫秒。大规模下的影响没有测量过。
- 有 Worker 失联时，EXPLAIN ANALYZE 默认要等约 60 秒，期间占用语句许可。
- Task 一直不停止时，Trino 会让查询失败，这里返回残缺的计划并写明缺了哪些。计算已经成功，不为几份统计让用户重跑。
- 观察关闭后，收集作业最多再存在约 5 秒，执行资源的释放相应推迟。
- 写者看不到读取进展，排查时要看收集作业的日志和查询详情。

## 何时重新评估

- 测量显示停止时的集中读取拖慢了动态过滤，或短读连接出现明显排队时，比较限制并发、合并读取和随节点信息推送。
- 普通查询的详情因一次重试不够而经常缺失，且确有人使用时，复核是否延长它的重试。
- 状态流本来就要改为按 Worker 多路复用时，重新比较由 Worker 推送统计的成本。
