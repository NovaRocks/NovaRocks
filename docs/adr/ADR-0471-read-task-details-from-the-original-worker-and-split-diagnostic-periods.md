---
id: ADR-0471
title: "Read Task details from the original worker and split diagnostic periods"
domain: [distributed-query-lifecycle, runtime-role]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0476
    scope: "Only the clause in decision 2 that makes the stage numbers of the first output execution equal to the fragment IDs. Keep the continued numbering of later output executions, the pipeline and operator numbers and the unchanged native identities."
    link: "ADR-0476-number-public-stages-from-the-root-of-the-plan.md"
partially-supersedes:
  - id: ADR-0350
    scope: "Only the part of decision 7 that covers replays by ordering three settings and keeps terminal information for one shared period. Keep local clocks, the call caps, the default windows, the abandonment period and that reads and replays never extend retention."
    link: "ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md"
  - id: ADR-0401
    scope: "Only the clause in decision 3 that gives query details one more try within the deadline of a single read. Keep the wait and cancellation of EXPLAIN ANALYZE, the failures that are never retried and the shared cleanup deadline in decision 4."
    link: "ADR-0401-collect-final-statistics-in-one-job-per-execution.md"
related:
  - "ADR-0312-observe-query-details-from-the-original-statement.md"
  - "ADR-0416-accumulate-task-cpu-and-physical-input-on-the-original-statement.md"
  - "ADR-0432-serve-the-trino-web-ui-from-the-coordinator.md"
  - "ADR-0452-report-statement-progress-and-usage-from-the-original-statement.md"
  - "ADR-0456-map-display-ids-once-per-distributed-plan.md"
  - "ADR-0465-describe-client-queries-from-facts-fixed-on-the-original-statement.md"
  - "ADR-0466-read-node-details-on-demand-and-name-process-memory-as-heap.md"
date: 2026-12-30
provenance:
  - "discussion: 2026-12-30, execution plans and Task diagnostics in the Trino web UI"
  - "reference: Trino 484, commit e2d50bb733e193607c44be84ad80ce2430ba1d01"
code-anchors:
  - "novarocks/server/coordinator/src/server/web_ui/task.rs (task)"
  - "novarocks/server/coordinator/src/server/web_ui/stage.rs (project)"
  - "novarocks/coordination/worker/src/coordination/task_info.rs (TaskInfoIndex)"
  - "novarocks/execution/types/src/operation.rs (OperationWaitCaps::protocol_retention)"
  - "novarocks/execution/kernel/src/runtime/task_measurements/pipelines.rs (PipelineShape::pipeline_id)"
  - "novarocks/sql/planner/src/explain/distributed_json/display.rs (PlanDisplay)"
  - "novarocks/coordination/host/src/diagnostics/collector.rs (CollectorInput)"
---

## 问题

查询的执行图、阶段统计和单个 Task 的明细分别由谁保管、保留多久？不同 Worker 建出的流水线怎样合并成一个阶段？

## 背景与执行事实

| 内容 | 保管者 | 谁会读 |
|---|---|---|
| 输出执行的计划、放置和 Task 摘要 | FE 的原语句记录 | 网页查询详情、原生详情 |
| 运行中 Driver 与算子的明细 | 接管该 Task 的 Worker 进程 | 点开这个 Task 的人 |
| 按停止版本冻结的最终统计 | 同一个 Worker 的节点执行记录 | FE 的收集作业，见 [ADR-0401](ADR-0401-collect-final-statistics-in-one-job-per-execution.md) |
| 关闭决定、提前中止和回执 | 同一个 Worker 的节点执行记录 | FE 的创建与关闭重发 |

Worker 按自己的计算宽度和扫描宽度建流水线，按构造次序从 0 编号。同一阶段的两个 Task 宽度不同，本机流水线 1 就可能是两件不同的事。原版网页只按 `pipelineId` 和 `operatorId` 对齐阶段与 Task 的算子。

公开明细给人看，保留多久由部署者决定。关闭决定用来回答重发，保留多久由协议决定。以前两者共用一个保留期，靠三个配置的大小关系保证重发还能得到回答，部署者因此不能缩短公开期。

原版的阶段性能图要等查询定稿才画。最终统计缺了，图上就永远缺一块。

## 考虑过的选项

- **把每个 Driver 的明细都传给 FE。成本否决。** Worker 退出后仍能查看。但所有查询都要付出传输和内存，而这些明细只在有人点开时才用到。Trino 484 的 Coordinator 也只在点开时请求完整明细。
- **原 Worker 答不出时用 FE 摘要顶替。设计否决。** 摘要里没有 Driver。返回它会让人以为看到了当前状态。
- **单独轮询诊断信息。成本否决。** Trino 484 这样做。这里的状态订阅已经持续上报，再加一路请求会重复采集和传输。
- **传输每个 Task 的流水线结构，在 FE 逐条比对后合并。成本否决。** 能合并宽度不同但局部相同的流水线。代价是跨端传结构，还要等齐全部 Task 才能编号。
- **让所有 Worker 建出相同的流水线。设计否决。** 编号最简单，但会为了显示改变执行。
- **提前渲染两种计划图。成本否决。** 反复查看时少编码几次，却让没人看的查询也付出编码和保留。
- **继续用配置的大小关系保护重放。设计否决。** 合法的失联超时可以短于一次在途创建。协议需要多久由操作决定，不能依赖部署者的取值。
- **查询详情只多读一次。设计否决。** 占用时间短。但 Worker 忙几秒，阶段性能图就不完整，而 FE 此时仍在清理期限之内。
- **当前页的读取等待算作阻塞。设计否决。** 统计起来简单。但慢扫描会显示成等上游，看不出时间花在读数据。
- **摘要归 FE，明细按需读原 Worker，两种保留期分开。采纳。** 与 Trino 484 的 TaskInfo 分工一致。

## 裁决

1. **明细只读一次，只问原 Worker 进程。** 先核对查看者对查询的权限，再在这条查询里找到 Task、节点和当时的进程，然后向该进程发一次限时的 `GetTaskInfo`。请求带完整的 Task 身份，走 Data 端点的短观察连接。核对不通过时不联系 Worker。FE 不保存回答，也不重试。换过进程的节点不能代答。这次读取不算协调方联系，不延长任何期限。
2. **公开号只算一次。** 首次输出执行的阶段号等于片段号。替换的输出执行从已用过的最大号之后开始，旧号不再指向别的工作。`pipelineId` 等于本机流水线号乘 4 加类别，`operatorId` 是算子在流水线中的真实位置，没有统计的算子也占位。原生身份不变。计划节点号沿用 [ADR-0456](ADR-0456-map-display-ids-once-per-distributed-plan.md)。

   | 类别 | 计算宽度 | 扫描 |
   |---|---|---|
   | 0 Serial | 1 | 没有扫描，或每个扫描都是单路 |
   | 1 ParallelScan | 1 | 至少一个扫描是多路 |
   | 2 ParallelCompute | 大于 1 | 任意 |

3. **同号合计，冲突就报缺失。** 阶段内按 `(pipelineId, operatorId)` 相加，不等齐全部 Task。同号的节点或算子类型不同时，这个阶段的算子合计标为 `conflicting`，各 Task 自己的明细照常保留。
4. **计划图在获准读取时才渲染。** 分片时提取一次类型化的展示事实，查询详情在锁外渲染成两种图。渲染不影响定稿。命中行过滤、列掩码，或提交者看不到计划中的某个名字时，整张图只留结构、扫描的公开表名和统计。FE 内存放不下说明时也退为这张图。
5. **公开明细与协议记录各有期限。**

   | 对象 | 从何时起算 | 期限 |
   |---|---|---|
   | 公开的 Task 明细 | Task 首次进入终态 | `task.info.max-age`，可以为 0 |
   | 关闭决定、提前中止、回执和内部最终统计 | Worker 首次接受关闭或提前中止 | 重发窗口加最长的单次调用 |

   协议期限由 FE 随创建头、Abort 和 Release 以相对时长带来，Worker 用自己的单调时钟计时。Abort 可能先于创建头到达，所以每个请求都要能单独建立记录。内部最终统计随节点执行的协议记录释放，没有自己的期限。两种读取都不续期，内部记录不能让已过期的明细重新可见。
6. **诊断摘要按周期取样，结论不等它。** Worker 每隔 `task.info-update-interval` 取一次首末时间、累计阻塞和输出缓冲，随原状态订阅带出。状态、用量和配额照原节奏上报。终态直接带出最后的读数。
7. **没得到回答就重试到清理期限。** 查询详情和 EXPLAIN ANALYZE 共用一份读取和同一个期限。Worker 明确回答没有、拒绝、身份不符或内容解不开时不重试。详情等到输出图的统计也不再待收才定稿，补充 [ADR-0465](ADR-0465-describe-client-queries-from-facts-fixed-on-the-original-statement.md) 裁决 3。SQL 终页和许可不等。
8. **算子时间按调用分成三段。** 接收输入、取输出和收尾各记 CPU 和 Wall，阻塞另记。执行时间是三段 Wall 之和，EXPLAIN ANALYZE 把一个节点的全部算子和实例相加，不取最大值，也不加阻塞。等待当前页读完计入取输出和调度时间，不计入阻塞。语句的 CPU 仍按 [ADR-0416](ADR-0416-accumulate-task-cpu-and-physical-input-on-the-original-statement.md) 取 Task 的读数，不由算子相加。关闭 CPU 计时就不读线程时钟，该 Worker 的 CPU 贡献为零。
9. **不按条数截断算子统计。** 实际消息超过方法的回复上限时，整份报告为不可用。每个算子的附加计数仍最多 64 项，超出的部分标明截断。
10. **FE 与全部 BE 成套升级。** 内部协议不保留旧字段、旧编号或双读路径。

## 接受的妥协（诚实记录）

Worker 退出、换进程或明细到期后，弹窗就打不开，只剩 FE 上的阶段摘要。弹窗比阶段卡新，两处的数字可以不同。

宽度类别不同的 Task 分列显示，即使局部流水线完全相同。这是为省去结构比对接受的，不是更好的分组方式。

长查询中先完成的 Task，它的内部统计要保留到节点执行释放，多占一段 Worker 内存。没人看的查询在 Worker 失联时也会重试到清理期限。这推翻了 ADR-0401 当时的成本判断，目前没有实测的额外开销。

关闭 CPU 计时会让首页、查询统计和 CPU 配额一起少算。这与 Trino 484 相同，但容易被当成只影响显示。

有人反复刷新详情时，同一张计划图会重复编码。

## 何时重新评估

- 若经常需要查看已退出 Worker 上的 Task，比较把明细写到外部存储的成本，不扩大 FE 的内存历史。
- 若诊断周期与状态上报的节奏冲突，或摘要明显变大，再比较独立请求。
- 若异构集群中分列让阶段图难以阅读，再评估比对流水线结构。
- 若重复编码成为可测的 FE 开销，再缓存渲染结果。
- 若失联期间的重试明显拖慢资源释放，用实测的缺失率和占用时间重定查询详情的重试范围。
- 若内部最终统计成为可测的 Worker 内存来源，再考虑在全部读者完成后提前释放。
