---
id: ADR-0318
title: "Account Worker memory by Trino query hierarchy"
domain: [memory-governance, runtime-role, configuration]
status: active
supersedes: []
superseded-by: null
partially-superseded-by: [ADR-0336]
partially-supersedes:
  - {id: ADR-0148-process-memory-capacity-authority.md, scope: "Process capacity authority and control floor"}
  - {id: ADR-0163-jemalloc-process-allocator-and-cgroup-memory-bound.md, scope: "Governed role capacity layout"}
  - {id: ADR-0167-size-banded-allocation-attribution.md, scope: "Accounting recipients and retirement"}
  - {id: ADR-0197-observation-owner-shards-and-coverage-shadow.md, scope: "Query memory accounting from observation owners"}
  - {id: ADR-0216-execution-vocabulary-participation-task-and-handles.md, scope: "QueryContext identity and scope"}
  - {id: ADR-0278-query-memory-follows-original-execution-ownership.md, scope: "Attempt Work account and residual handoff"}
  - {id: ADR-0282-be-query-memory-is-decided-by-the-original-work.md, scope: "Work limits and first failure publication"}
  - {id: ADR-0307-memory-waits-follow-original-work-and-step-boundaries.md, scope: "Settlement scan and wake source"}
  - {id: ADR-0313-driver-owns-time-slices-and-bounded-work-pages.md, scope: "Memory settlement pages and driver publication"}
date: 2026-12-09
provenance:
  - "Discussion: Worker pool, Trino statistics and first qualifying report"
code-anchors:
  - "novarocks/resource/memory/src/query_pool.rs (LocalMemoryManager, MemoryPool, QueryContext)"
  - "novarocks/resource/memory/src/query_pool/limit.rs (AttemptMemoryLimit)"
  - "novarocks/native-adapter/src/worker_task_execution/participation_host.rs (InstalledParticipation)"
  - "novarocks/execution/kernel/src/runtime/task_measurements.rs (TaskExecutionMeasurements)"
  - "novarocks/query/trino-http/src/query_detail.rs (QueryStats)"
---

## 问题

怎样按 Trino 的节点、Query 和 Task 层级报告 Worker 内存，并保留真实释放、预付出资和查询尝试的失败归属？

## 背景

普通 Rust 分配可以通过分配钩子记录事实。可恢复的失败由原执行安全点交付。查询重试会创建新的 Participation，有时前一次尝试仍在同一 Worker 退出。Root 输出的生命周期也可能越过 Task 的终态和客户端 ACK。

## 考虑过的选项

- 保留按尝试的 Work 与预领量子。设计否决。QueryId 的节点用量需实时汇总，封口后仍存活的裸分配由节点继续计量。
- 将 Query 已计和序号放在同一个 128 位 CAS 中，取得最早一次越线。设计否决。部分平台会为读取执行读改写，Linux amd64 还会引入新的 CPU 条件。
- 以普通的 64 位原子加报告，用每次尝试的首因槽登记合格报告。采用。Driver 读取发布状态和字节时使用 64 位以内的原子。

## 裁决

1. Worker 持有唯一 `MemoryPool` 和 QueryId 弱注册表。进程上界 P 扣除 headroom 和未来的缓存预算后得到池容量。headroom 与管理员节点查询上限分别默认 P 的 30%。Query 上限冻结为管理员值与会话值中的较低者。Coordinator 保留原进程观测。
2. Task 与具名子上下文汇总到同一 Query。每次可计费的绑定切换、driver 轮次退出、异步 poll 退出和阈值命中发布单个 TLS slot 的增量。步界只比较当前已计与本线程的正增量，越限时经同一报告入口交付事实。预付覆盖内的观测作用域复用原线程增量。
3. 正报告在使 Query 超限时获得登记资格。本次尝试中第一个成功登记的报告保留上限、加法之前的余额及本次增量。安全点遇到发布中的槽便结束本轮，后续继续读取。退款后，本次尝试的已登记原因仍然成立。后续尝试使用自己的槽。
4. 原预付域向所属上下文和节点池暂留额度。失败的申请撤销暂留。真正的实物兑现同一笔额度，退款由实际持有者完成。原请求先登记池下降版本，复查后停放。钩子发出可合并的非阻塞信号，Worker runtime 把它传给原等待机制。
5. 原 allocation tail 保持 8 B、稳定记录保持 64 B。scope 关闭时将还活着的裸分配转到节点残留。保留输出的实际持有者继续拥有原 scope。最后一个别名退出后，原退款才降低节点池余额。
6. Task 终态封存同版本的 current、peak 和 byte·ms。FE 沿原查询汇总 Task 状态，渲染 `EXCEEDED_LOCAL_MEMORY_LIMIT` 和 Top Consumers，stage 标签使用查询详情的编号。FE 查询历史由既有条数和最小年龄约束。

## 接受的妥协

首因代表一次真实越限，竞争报告可按登记成功的次序被采纳。同一截面可能还留有其他线程的未报告增量。S1 的普通分配可能使池暂时超额，预付路径检查池余量。池、归属计数、RSS 和分配器统计各有独立观察来源。

## 何时重新评估

接入缓存份额、节点压力等待和集群级内存协调时，复用原池余额与退款通知，再验证同节点并发和真实退出。若共享计数的实际争用显著，再评估分片，同时保留上报误差界、首因语义和退款守恒。
