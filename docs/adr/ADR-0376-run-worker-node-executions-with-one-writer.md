---
id: ADR-0376
title: "Run each Worker node execution with one writer and each Task with one execution job"
domain: [distributed-query-lifecycle, backend-architecture, pipeline-execution]
status: active
supersedes: [ADR-0211]
superseded-by: null
partially-supersedes:
  - id: ADR-0193
    scope: "Replace settlement barriers and causal handoff with ordered proposals and stop acknowledgement. Keep the single decision owner, original failure and refinement before sealing."
    link: "ADR-0193-task-conclusion-proposals-and-settled-points.md"
  - id: ADR-0161
    scope: "Replace Worker handoff refusal and serial preparation within a node execution. Keep pure local programs, exact identity, separate acceptance and installation, observation and real exit."
    link: "ADR-0161-pure-local-programs-and-supervised-task-lifecycle.md"
  - id: ADR-0218
    scope: "Replace Worker control work credentials and reserved reporting positions with supervised jobs. Keep launch restrictions, original custody through exit and unrelated work credentials."
    link: "ADR-0218-work-credentials-and-credentialed-entries.md"
related:
  - "ADR-0211-deterministic-control-runtime-and-task-ownership.md"
  - "ADR-0340-query-failure-isolation-and-bounded-waits.md"
  - "ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md"
  - "ADR-0355-supervise-role-coordination-separately-from-query-execution.md"
  - "ADR-0360-own-rpc-dials-in-the-pool-and-clean-up-dispatched-nodes.md"
  - "ADR-0370-run-each-logical-execution-with-one-writer.md"
date: 2026-12-23
provenance:
  - "discussion: 2026-12-23 Worker ordering, parallel preparation, termination and recovery"
  - "reference: Trino 2162c006a71, SqlTask.updateTask and SqlTaskManager"
  - "reference: RisingWave 1853d73335, src/stream/src/task/barrier_worker/mod.rs"
code-anchors:
  - "novarocks/worker/src/coordination/worker_control.rs (Worker::decide, Worker::joined)"
  - "novarocks/worker/src/coordination/writer.rs (NodeTask::drive, NodeTask::turn)"
  - "novarocks/worker/src/coordination/writer/effects.rs (NodeTask::perform, NodeTask::close_admission)"
  - "novarocks/worker/src/coordination/execution_job.rs (ExecutionService::accept, Job::run)"
  - "novarocks/worker/src/coordination/supervision.rs (Guard::supervise, NodeTask::take_over)"
---

## 问题

同一 Worker 上有多个查询，每个查询又可能有多个 Task。谁决定一次请求是否已接管，谁可以启动或停止执行，决定者失效后又由谁回答已在途的请求并回收资源？

## 背景与执行事实

创建、安装、启动与退出发生在不同时间。编译可能占用 CPU，应用 Split 可能等扫描队列，最后一名 Driver 也可能刚报错就退出。与此同时，FE 可以重发、撤回、取消或中止。即使计算成功，客户端仍可能在读 Root 末页。必须让控制请求继续前进，保留准确的重放结果，区分协议决定与实际退出。

## 考虑过的选项

- **保留共享调度器和逐项交接的工作凭证，成本否决。** 预先分配每次交接的位置能限制排队，也让线程和交接位置影响外部重试。准备容量、RPC 输入和活跃 Task 已在各自入口计量，内部预约还要求每个失败路径退还多套位置。
- **按 Task 分锁，成本否决。** Trino 在 Task 内串行安装，允许同一查询的不同 Task 并行准备。这里的创建头、观察修订号、共享事实、放弃与关闭覆盖整份节点执行。分别加锁还要为跨 Task 的关闭和观察确定次序。
- **按节点执行串行裁决，按作业推进耗时步骤，采用。** RisingWave 的本地屏障由一个任务推进。每份节点执行把需要排序的消息放入一条先进先出队列，免去合并多路事件的优先级。Rust 任务 panic 可能留下半次状态变更，额外的外层监督负责保住已发布的决定和已启动的作业，避免让同进程的其他查询失败。
- **在准备队列增加查询间轮转，待评估。** 编译用实际准备线程，全进程按接管次序取工作。轮转要维护每个查询的等待队列，尚无饥饿测量支撑这个成本。

## 裁决

1. Worker 控制任务独占节点实例的创建、路由变更、排空和移除。每份节点执行在角色协调运行时上有一个 Tokio 任务，只有内层写者推进它的协议核心。共享控制任务损坏走进程停止，单个写者损坏仅使原节点执行失败。
2. 按入队次序处理请求、提议与作业回报。每轮先确认是否到了放弃检查时间，再圈定本轮已有的消息，处理完这批和已观察到的退出后才检查放弃。最近访问取身份和授权核对通过的请求的到达时间，先处理本轮的恢复订阅。排空生效后新创建头返回 `Gone`，已经接管的工作沿原路径停止。
3. 写者就地处理短状态变更、发布和回复，耗时的准备、更新、停止通知、释放和析构由作业执行。撤回不等应用中的 Split 或过滤器，应用结束后仍按实际结果回复原请求。内部队列积压用于诊断，创建和更新不因交接位置不足而回忙。准备总数按配置的线程数控制，同一节点执行可以并行准备。取消尚在排队的工作立即归还位置和字节。
4. 每个已接管 Task 有一个执行作业贯穿准备、等待启动、运行、停止、资源退休和接收端清理。写者先接手 Root 通道再发布安装，先发布运行状态再给启动许可。提议只交接事实，写者按次序选取结论，封存前可用原始失败细化派生中止。最后一个 Driver 先报失败再报组停止。作业等写者确认组停止后按原结论退休资源。结论封存且该 Task 的应用作业已退出，写者才许可接收端收尾。终态发布、资源退休和作业真实退出各有自己的证据。
5. Root 末页发布后可以满足生产者的完成条件。Task 退出后原节点继续保管结果，读与封读在原通道上排序，迟到的合法确认仍可处理。保留期满后对外回答已消失，实际清理仍由原作业负责。
6. 写者失效时监督者封住入口，保留已提交回复，按原关闭决定关闭或撤销数据面授权并封读。为仍缺结论的 Task 发布协议所有者失败，向待决请求回复 `OwnerFailed`，再接续停止与清理。清理 panic 留下诊断，未退出的作业继续保管。正常移除须等原实例退出，停机到期则报告仍在执行的工作。

## 接受的妥协（诚实记录）

同一节点执行的短操作共用一个写者，突发请求可能积压，超过原期限会使查询失败。先到的查询也可能占满准备线程。保留回复与原作业使失效时可以继续交代结果，代价是清理卡住时记录可能比外部可见期更长。

## 何时重新评估

- 若消息字节、等待时间与进程内存压力有稳定关联，重新评估按实际资源背压或预留交接位置。
- 若单个写者的裁决耗时主导大查询延迟，重新评估分区裁决和跨 Task 的同步成本。
- 若准备等待分布显示其他查询持续饥饿，再比较轮转与全进程先到先取。
