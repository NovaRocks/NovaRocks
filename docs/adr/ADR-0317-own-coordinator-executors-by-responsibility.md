---
id: ADR-0317
title: "Coordinator executors own work by responsibility"
domain: [runtime-role]
status: active
supersedes: []
superseded-by: null
partially-superseded-by: [ADR-0321]
partially-supersedes:
  - id: ADR-0198
    scope: "Fixed worker and queue capacity for synchronous coordinator command and Connector I/O. Original authorization, publication and actual convergence remain active."
    link: "ADR-0198-one-logical-execution-owner-for-every-distributed-intent.md"
related: [ADR-0147, ADR-0218, ADR-0316]
date: 2026-12-10
provenance:
  - "discussion: 2026-12-10 coordinator executor ownership and leaf work"
code-anchors:
  - "novarocks/query/statements/src/cpu.rs (ElasticExecutorOwner, DispatchExecutorOwner, CoordinatorCpuExecutorOwner)"
  - "novarocks/query/statements/src/cpu/queue_slots.rs (CpuQueueSlots)"
  - "novarocks/server/coordinator/src/task_execution/blocking_io.rs (ConnectorBlockingIoSupervisor)"
  - "novarocks/server/coordinator/src/state_store/executor.rs (StateStoreExecutor)"
  - "novarocks/server/coordinator/src/application.rs (CoordinatorApplicationHost)"
---

## 问题

FE 怎样给语句分派、同步 Connector I/O、StateStore 与定长计算提供线程，并分别确认它们的实际退出？

## 背景与执行事实

| Owner | 入口 | 工作 |
|---|---|---|
| Query Application | `DispatchExecutor` | SQL 分析、规划轮次、同步命令与原 child Work 的元数据 DELETE |
| Connector I/O 监督者 | `ConnectorIoExecutor` | 执行期 split 枚举、split source 和分配关闭 |
| StateStore host | `StateStoreExecutor` | 原事务阶段、打开、清扫与关闭 |
| FE 组合层 | `CoordinatorCpuExecutor` | 内部结果及 Provider creator 的定长计算 |

三个弹性实例从零线程开始。一次提交认领一个空闲线程，或登记一次 OS 启动。空闲回收固定为 60 秒，沿用 Trino dispatcher 所用的 JDK cached thread pool。线程存活、业务闭包运行和 OS 启动失败按 `executor` 标签分别计量。

## 考虑过的选项

- **同步工作使用定长池与积压队列（设计否决）。** 当前同步路径存在跨语句依赖。增加线程或拆成数个固定池，仍可能出现已准入作业因缺少线程无法启动。
- **单个进程级弹性池（设计否决）。** 共用池会耦合语句、Connector 与 StateStore 的退出责任。Trino 将 dispatcher 与执行期调度分开。
- **将 split I/O 迁到异步调度（待评估）。** 需要 Connector 的原生可取消 I/O 与退出接口。

## 裁决

1. **按职责分派。** 已获准语句沿原 Work 或 Source 认领弹性线程。Store 打开、清扫和关闭由原宿主授权。并发继续由 ADR-0147 的语句准入决定。弹性实例无待运行 FIFO；提交者保管原作业，直到与关闭互斥的一次性发布。
2. **叶子作业。** 线程可等本作业的同步 SDK、事务阶段或阻塞 I/O。依赖另一个作业、语句或进程内发布推进的等待由原异步 owner 承担，跨实例同样适用。已知待迁出点为 Iceberg `AlterRef` 与受保护 `FastForwardBranch` 的表级协调。普通 DDL、开发文档过期 CALL 和 DevMemory DROP CATALOG 的路径见 [ADR-0316](ADR-0316-drop-uses-catalog-facts.md)。
3. **定长 CPU 统一等位。** 实际执行线程数为 W，队列提供 W 个待接位置。各类共用位置，类内 FIFO，积压类轮转；一类可独用空位。取消、到期或丢弃撤回同一登记。位置交付后由接收者保管；实际出队归还位置，已开始作业按原回执观察退出。
4. **按 owner 关闭。** Root 和控制工作排空后，Connector 收齐操作退出并 join 本实例，StateStore 结清原 Store 并 join 本实例，最后关闭 dispatcher 和固定 CPU。关闭期限到达时保留原 join 和未结义务。已承担的 Store 回滚、关闭、证据读取和证据释放遇暂时建线程失败，由原阶段退避重试。

## 接受的妥协（诚实记录）

同步 I/O 或管理语句集中到达可能增加线程和栈占用。OS 拒绝建线程时保留底层原因并投影资源失败。已知跨作业等待在迁出前仍可能长期占住线程。

## 何时重新评估

Connector 有原生可取消异步 split 接口时，评估是否仍需要同步 worker。部署持续出现 OS 启动失败或可测量的线程栈压力时，用实例指标定位工作来源，再评估准入或 I/O 迁移。
