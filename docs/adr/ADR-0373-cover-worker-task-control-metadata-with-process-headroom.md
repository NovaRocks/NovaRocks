---
id: ADR-0373
title: "Cover Worker task control metadata with process headroom"
domain: [distributed-query-lifecycle, memory-governance]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0315
    scope: "Only query memory attribution of the observation index and retained control state. Preserve revision tracking, resumption, retention and reply capacity checks."
    link: "ADR-0315-resume-task-observation-by-source-revision.md"
date: 2026-12-23
provenance:
  - "discussion: 2026-12-23 Worker task control metadata and query memory limits"
code-anchors:
  - "novarocks/coordination/worker-decisions/src/node_execution.rs (NodeExecutionCore)"
  - "novarocks/coordination/worker-decisions/src/observation.rs (ObservationSource::publish, CoveredSubscriberState::note_change)"
  - "novarocks/coordination/worker-decisions/src/node_execution/completion.rs (NodeExecutionCore::compact)"
  - "novarocks/resource/memory/src/pressure.rs (target, decide)"
  - "novarocks/worker/src/coordination/process_memory.rs (WorkerTaskControl::protect_process_memory)"
---

## 问题

Worker 为 Task 接管、状态续接和关闭后重放保留的控制记录，是否应计入单个查询的内存上限？

## 背景与执行事实

同一次查询执行在一个 Worker 上共用一个 NodeExecution。Task 停止计算后，协调者仍可能重连或重发请求。

| 持有者 | 保留内容与增长方式 |
|---|---|
| `NodeExecutionCore` | 按 Task 身份保存接管与执行状态。退出后按协议压紧记录，保留期内仍能处理晚到请求。 |
| `ObservationSource` | 每个 Task 的状态和最终计数各有一个键。发布新状态时替换旧值并移除旧修订号，索引只指向当前值。 |
| `CoveredSubscriberState` | 对尚未交付的同一键保留最早未覆盖的位置，更新待发值。新一代订阅替换旧一代。 |

记录数随不同 Task 的数量增长。同一 Task 反复更新状态不会留下逐版本的历史。实际内存还取决于每条记录引用的内容。

## 考虑过的选项

- **采用进程预留。** Trino 484 的 [SqlTaskManager](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/execution/SqlTaskManager.java) 保存 Task，[SqlTask](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/execution/SqlTask.java) 用版本和监听器通知状态变化。输出缓冲显式使用查询内存上下文，管理表和通知状态没有单独向查询登记。未跟踪的堆分配由进程预留覆盖。Worker 可沿用已有的预留与物理校正。
- **按查询单独记账，成本否决。** 这样能把控制记录的增长归到产生它的查询，但需要在接管、订阅切换、压紧和关闭时管理内存上下文，并处理跨越查询寿命的分配。目前没有实测表明这种精度能改善限额或仲裁结果。
- **恢复 Task 数量上限，设计否决。** 固定数量容易检查，但相同数量的 Task 可以持有不同大小的状态。用数量拒绝请求会让仍有容量的 Worker 拒绝合法计划。

## 裁决

1. **按用途区分内存。** Task 控制记录、观察事实、修订号索引、订阅待发变更与压紧后的控制记录由 Worker 进程预留覆盖。不给这些元数据单设 `QueryContext` 子上下文，不计入查询上限或节点池已计，关闭时也不为它们新增节点残留转账。执行数据和输出缓冲继续按原持有者记账。控制记录引用已有数据时不改变其原有归属。
2. **按协议释放。** 保留源修订号续接、按键合并、回执容量检查和原关闭期限。不得为节省元数据而提前丢弃仍需补发的事实。此项仅替代 [ADR-0315](ADR-0315-resume-task-observation-by-source-revision.md) 中索引和保留状态按查询归属的约定。
3. **按进程用量处理压力。** 按 [ADR-0345](ADR-0345-park-growing-tasks-and-protect-the-worker-process.md) 从分配器采样估算池外用量。超出预留的部分压低有效池容量，回收后仍达到进程上界时按原规则选择可中止的查询。

## 接受的妥协（诚实记录）

极宽计划或多条查询同时保留大量 Task 时，控制元数据可能挤占其他查询可用的容量。有效池缩小能反映整体压力，查询余额和 `Top Consumers` 无法单独指出这部分开销的来源。进程保护也可能选中另一条执行数据较多的查询。

## 何时重新评估

若实测控制记录持续占用显著的进程预留，或多次确认仲裁因漏计这部分内存而选错查询，再比较按查询汇总的收益与跨生命周期记账的成本。区分记录数、实际存活字节和进程驻留量，单凭 Task 数量无法判断影响。
