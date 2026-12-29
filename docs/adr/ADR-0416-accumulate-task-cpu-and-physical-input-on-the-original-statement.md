---
id: ADR-0416
title: "Accumulate Task CPU and physical input on the original statement"
domain: [distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0453
    scope: "Only the source of physical input changes to reader delivery."
    link: "ADR-0453-count-physical-input-at-reader-delivery.md"
date: 2026-12-26
provenance:
  - "discussion: 2026-12-26 statement usage, thread CPU and terminal Task observations"
  - "reference: Trino 484, commit e2d50bb733e193607c44be84ad80ce2430ba1d01"
code-anchors:
  - "novarocks/execution/kernel/src/runtime/task_measurements.rs (measure_cpu)"
  - "novarocks/coordination/worker/src/coordination/statistics.rs (TaskStatisticsProducer)"
  - "novarocks/coordination/host/src/protocol_facts.rs (AttemptUsage)"
  - "novarocks/query/statement-context/src/statement_usage.rs (StatementUsageReader)"
---

## 问题

一条语句可以启动多段分布式计算。运行进展、逻辑终态、实际停止与许可归还可能交错，怎样在任意时点读出这条语句已经消耗的 CPU 和物理输入？

## 背景与执行事实

| 边界 | 已知事实 |
|---|---|
| 执行线程 | DriverRunner 在不同线程上分步推进处理与退出。异步写入在独立的 Task 作业中推进。每次挂起后都可能换线程。退出职责见 [ADR-0387](ADR-0387-runners-own-operator-exit-and-stop-waits-only-for-local-work.md)。 |
| Worker | 一个 Task 的逻辑终态可以早于实际停止。周期样本可能合并，短 Task 甚至没有普通样本。停止回执与状态各有自己的版本。 |
| FE | [ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md) 的单写者知道本次执行的完整 Task 身份。可选详情可能因空间不足而放弃。最终统计另由 [ADR-0401](ADR-0401-collect-final-statistics-in-one-job-per-execution.md) 的收集作业处理。 |
| 原语句 | 主计算、辅助计算、重试的实际工作都属于发起它们的同一代登记。原语句可以先归还许可，再收到工作结束的消息。[ADR-0308](ADR-0308-statement-execution-statistics-follow-original-task-work.md) 的终页统计仍遵守原有完整性要求。 |

## 考虑过的选项

- **按执行片段计线程 CPU，沿状态和停止回执汇总（采纳）。** Trino 484 的 Driver 在同步处理范围内使用 OperationTimer，TaskContext 汇总 pipeline。NovaRocks 的写者会在 Driver 返回后继续工作，因此还要覆盖写入作业的每次轮询。
- **按进程或墙钟估算（设计否决）。** 进程计数包含其他并发语句。用开始到结束的时长会把排队和阻塞算作执行 CPU，跨线程相减也没有意义。
- **等最终统计或遍历详情（设计否决）。** 无法覆盖运行中的读数。等待停止还会把清理时长传给排队的后继语句。放弃详情的语句同样需要计量。
- **将身份传入每个 SDK 和后台线程（成本否决）。** 可以扩大覆盖，但要让共享的解码、存储、网络作业逐项分摊成本。现有线程片段已经能覆盖执行和写入的主路径。

## 裁决

1. **同线程成对读数。** 分别包围一次 `driver.process`、执行器推进的一步退出、Task 写入作业的一次 `poll`。每次返回前结束计时，挂起期间不持有起点。最后一步包含本地退出和计量阶段退役，先累计再履行组完成与调度器关闭义务。时钟失败、倒退或单 Task 累加溢出沿原失败路径处理，保留已有首因与必要清理。
2. **每个 Task 只有一份计数。** `TaskExecutionCounters.cpu_time_nanos` 和 `physical_input_bytes` 都保留存在性。未取得读数时缺失，已知无工作时为零。扫描按原读取路径实际收到的字节累计，保留失败或取消前读到的片段。缓存命中、写出、交换和逻辑行宽不增加扫描量。
3. **按接纳顺序取数。** 普通采样先领序号，在锁外收集 Split 和内存。进入生产者锁后淘汰旧请求，接纳时才读执行计数。逻辑封存重新取数并阻止旧样本覆盖。实际停止再从原计量源读取。例子中普通样本为 2，逻辑终态为 9，停止为 12，FE 依次增加 2、7、3。停止仍为 9 或未知时最后只增加 0，未知不能证明精确终值。
4. **一个冻结槽只贡献一次。** FE 按完整 Task 身份定位槽位，每项分别保留最近有值的基数。接纳状态批次前检查倒退，缺项保留贡献。实际停止补差后关闭该槽，重复停止和迟到状态都不再增加用量。状态版本和停止版本不互相排序。共享阶段不沿每条引用路径重复相加。
5. **按原登记归集。** 各执行只持有原语句的计数写入端。纳秒、字节独立饱和到 `u64::MAX`，仍推进槽位并交付原事实。读端以常数开销分别读两项，CPU 在语句总量上四舍五入一次，商加余数达到半毫秒时的进位。最大读数为 18,446,744,073,710 毫秒。字节不换算。读数不保活许可、详情或会话。
6. **归还照常发生。** 如需观察实际归还，在调用前读数，只有调用确实归还许可时才采用。撤回未获授的位置和重复结算都不再记录。晚到用量仍可更新原读者，不延长许可或向后继登记追收。

## 接受的妥协（诚实记录）

线程时钟有分辨率和调用成本，极短片段可测得零。FE 规划、独立后台工作和未收到的尾部差额可能使累计低于整机消耗。Trino 484 的 Parquet 数据源在文件系统缓存之上计数，NovaRocks 沿用缓存之下的实际输入，同一热读的数字可能更小。

两项原子读数可以来自不同时刻。锁外刷新与归还的读数也可能乱序，消费者须按维度处理。语句饱和后只保留下界，沿用 Trino 组用量饱和的取舍，允许合法大工作量完成。上述读数不能作为完整终页统计或精确结算凭据。

## 何时重新评估

- 执行或写入的主要计算移到独立线程，或进程与 Task 对照显示稳定且显著的漏计时，重评后台归属和身份传播成本。
- 若高频轮询的时钟开销成为实测瓶颈，比较替代计时边界及其覆盖误差。
- 若产品要求缓存上层读量、精确追收、原子快照或可表示范围之外的计费，先另定读取单位、关闭时点和完整性契约。
