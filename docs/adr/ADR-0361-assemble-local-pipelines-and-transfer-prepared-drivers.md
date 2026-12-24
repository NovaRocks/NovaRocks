---
id: ADR-0361
title: "Assemble local pipelines from bound layouts and transfer prepared drivers to the executor"
domain: [pipeline-execution]
status: active
supersedes: []
superseded-by: null
date: 2026-12-21
provenance:
  - "discussion: 2026-12-21 local pipeline assembly and Task preparation"
code-anchors:
  - "novarocks/execution/local-program/src/layout.rs (StaticLayout)"
  - "novarocks/execution/kernel/src/exec/pipeline/builder/compiled.rs (build_node)"
  - "novarocks/execution/kernel/src/exec/pipeline/executor.rs (prepare_pipeline_execution_from_graph)"
  - "novarocks/execution/kernel/src/exec/pipeline/driver_batch.rs (Runners, build)"
  - "novarocks/execution/kernel/src/exec/pipeline/global_driver_executor.rs (GlobalDriverExecutor::submit)"
---

## 问题

Worker 如何装配深而宽的本地程序，并把完整 Task 的执行权从准备方交给共享执行器？

## 背景与执行事实

| 阶段 | 能决定的事实 |
| --- | --- |
| 本地编译 | 普通节点按单父关系消费，多播有显式的分支和接收端。关系嵌套深度与值类型嵌套深度独立。 |
| 流水线装配 | StaticLayout 持有有序的槽位与值绑定。输出可重复读取同一位置，分区表达式另有输入。 |
| Task 准备 | 扫描并行度、共享阶段、接收端和写入汇总都能影响实际 driver 总数。根流水线的并行度只说明其中一部分。 |
| 服务提交 | 多个 Task 共用一个 FIFO。启动、阻塞、唤醒和退出都需要找到原来的 DriverRunner。 |

## 考虑过的选项

- 为节点、列、引用和 driver 各设固定额度，拒绝成本低，但同样数量的实例可能有完全不同的内存需求，深树在额度内也可能耗尽线程栈。因设计不合适放弃。
- 序列化布局后比较摘要便于跨边界复用。这里没有跨进程或缓存消费者，实际取列仍需位置和类型。因重复计算和维护成本放弃。Trino 484 的本地规划也直接使用列位置。
- 如 Trino 484 一样把部分创建工作推迟到首次执行，可减少早期取消的成本。但安装后创建失败会改变完成组和写入收尾。保留类似 Velox 普通并行路径的整批创建时序。
- 分段入队可以缩短单次锁占用，但要定义交错顺序和部分接手后的回滚。当前缺少锁竞争收益的测量，暂缓。

## 裁决

1. 在构造处核对单父使用关系。连续投影和聚合迭代装配，其余递归边经过栈保护。按分支顺序连接流水线范围，避免逐层复制整棵子树。保留真实编号、长度和分配的可表示性检查。
2. 消费者按原槽位、顺序、类型、物理载体和独立空值规则绑定。投影按实际位置取列，重复取列不合并，路由按已绑定的表达式计算。外部协议和类型深度仍由原边界约束。
3. 全部流水线定型后按实际并行度受检求和。按 ADR-0337 对调度器唤醒队列和 Runner 批的首次整块增长分别检查查询额度。其他 Task 分配沿用原归属，服务 FIFO 按服务归属预留。区分表示失败、查询拒绝和分配失败。
4. 安装前建齐整批。提交前保留每个原 Box，锁内先确保整批容量，再按原顺序转交；拒绝时保留原批处理首因与清理。阻塞、重排队和退出继续移动同一对象。释放锁后再上报错误和推进清理，未就绪的退出仍由原持有者负责。被拒绝的整批由执行作业推进退出，见 [ADR-0383](ADR-0383-runners-own-operator-exit-and-stop-waits-only-for-local-work.md)。

## 接受的妥协（诚实记录）

栈保护需要额外栈空间。启动前创建会为还没运行就被取消的 driver 付费。两处增长检查无法预知整棵图的峰值。整批交接的锁内工作随实际 driver 数线性增长，服务队列可在 Task 结束后保留容量。

## 何时重新评估

- 出现深树栈开销、装配复制或宽布局比较的实测瓶颈，或有明确的跨进程布局身份需求。
- 早期取消的实例占用成为主要内存成本，或安装后的失败与写入清理可以统一处理。
- 同机短查询的延迟能归因于大批次入队持锁，或服务 FIFO 的常驻容量影响并发。
