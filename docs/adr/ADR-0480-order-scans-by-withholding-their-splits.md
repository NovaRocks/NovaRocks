---
id: ADR-0480
title: "Order the scans of a join by withholding their splits"
domain: [distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0399
    scope: "Rule 3 only. The writer also looks again when the last build scan ahead of a source is placed. The other rules remain."
    link: "ADR-0399-let-the-execution-writer-own-split-assignment.md"
related:
  - "ADR-0390-place-splits-by-outstanding-weight-and-seal-targets-independently.md"
  - "ADR-0481-wait-for-runtime-filters-once-before-the-first-split.md"
date: 2026-12-31
provenance:
  - "discussion: 2026-12-30 至 2026-12-31 推送式交换下的分阶段执行"
  - "reference: Trino 484 e2d50bb733e, PhasedExecutionSchedule"
code-anchors:
  - "novarocks/execution/physical-plan/src/wait_graph.rs (WaitGraph::add_split_order_waits_observed)"
  - "novarocks/coordination/host/src/split/supply.rs (SplitSupply::release_successors)"
  - "novarocks/query/statements/src/sql/session.rs (ExecutionPolicy)"
---

## 问题

Join 的构建侧还没读完时，怎样避免探测侧抢先占用队列和内存，又不改变 Task 的安装方式？

## 背景与执行事实

Trino 484 的 `phased` 策略推迟启动探测侧的 Stage。它的 Exchange 由下游拉取，晚创建的 Task 不影响上游保管输出。

NovaRocks 的 Exchange 由上游推送。放置在执行开始时一次冻结，发送方要等每个接收端安装完毕才打开。推迟创建 Task 就要为缺席的接收端另建一套保管和推进机制，而放置早已冻结，也换不来重新选址的机会。

真正占用资源的是 Split。没有 Split 的扫描 Task 只有编译结果和空闲的 Driver。

## 考虑过的选项

- **推迟创建探测侧 Task**。照搬 Trino 的动作。需要为尚未安装的接收端保管输出。设计否决，除非放置改为分段决定。
- **构建侧全部执行完再放行**。峰值最低，但读取和构建不再重叠，也比 Trino 更严。设计否决。
- **照常安装，只推迟取 Split**。采用。沿用原有的安装、推送和过滤路径。

## 裁决

1. **只限制供应。** `phased` 照常放置和安装全部 Task。前驱没有放置完时，FE 不向被推迟扫描的来源取批，延后打开的来源也先不打开。普通来源在执行初始化时已经打开，但不取批就不读清单。`all-at-once` 不加这层约束。取值名和默认值与 Trino 相同。
2. **放置完就放行。** 前驱的来源已经读尽且每个 Split 都选定了目标，或该扫描已不再需要，后继即可开始。不等前驱的 Task 读完，也不等封口得到确认。
3. **前驱取自 Join。** 探测侧的扫描等本 Join 构建侧的扫描。继承来的约束只沿探测侧向下传，构建侧重新开始。一次性产出结果的聚合截断约束，逐批产出的聚合不截断。多处共用的扫描只保留每条路径都有的约束。
4. **活性优先。** 先定下计划自身的依赖，再定过滤的等待，最后在同一张等待图上逐组试加调度约束。一组是一个 Join 与一个探测扫描，任一条边成环就撤回整组。
5. **一个起点。** 过滤的首等与调度等待都从允许分派时起算，两者可以重叠，不会先后相加。

## 接受的妥协（诚实记录）

空闲的 Task 仍持有编译结果和 Driver。前驱只有少量 Split 时很快就放置完毕，两侧随后同时运行，收益很小。限制重叠可能让读取和构建都不忙时也不能并行，所以保留 `all-at-once` 供对照。撤回整组会让少数能部分分阶段的计划完全不分阶段。窗口按扫描和目标分别计算，不看其他查询的负载。

## 何时重新评估

- 若放置改为按阶段决定，重新评估推迟创建 Task。
- 若空闲 Task 的内存或 Driver 占用成为主要成本，重新评估按需安装。
- 若窗口改为按 Worker 汇总全部查询，重新核对第 2 条能否及时放行。
- 若因成环而撤回的计划占比明显，评估更细的分组。
