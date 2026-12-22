---
id: ADR-0355
title: "Supervise role coordination separately from query execution"
domain: [distributed-query-lifecycle, runtime-role, cluster-membership]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0360
    scope: "Decision 3 only. The pool owns initial connection work. Caller withdrawal or expiry no longer triggers another election."
    link: "ADR-0360-own-rpc-dials-in-the-pool-and-clean-up-dispatched-nodes.md"
partially-supersedes:
  - id: ADR-0211
    scope: "Scheduling and supervision of membership, worker announcements, control connections and query cleanup. Existing task decisions, Work custody and protocol retention remain active."
    link: "ADR-0211-deterministic-control-runtime-and-task-ownership.md"
date: 2026-12-19
provenance:
  - "discussion: 2026-12-19 role-local scheduling, single-writer membership and original job custody"
related:
  - "ADR-0368-run-each-logical-execution-with-one-writer.md"
code-anchors:
  - "novarocks/resource/api/src/stop.rs (StopSource)"
  - "novarocks/coordination/runtime/src/scope.rs (JobScope)"
  - "novarocks/rpc/coordinator/src/transport/dial.rs (start)"
  - "novarocks/server/coordinator/src/topology/membership.rs (Membership)"
  - "novarocks/server/coordinator/src/coordination/running.rs (Running::install, Running::shutdown_until)"
  - "novarocks/server/coordinator/src/query_reaper.rs (QueryReaper)"
  - "novarocks/server/worker/src/worker_announce.rs (WorkerAnnounceSupervisor)"
  - "novarocks-server/library/src/supervisor/final_stop.rs (ProcessOwner)"
---

## 问题

数据执行繁忙时，如何让角色持续获得放置和清理所需的控制信息，同时保住原工作及其真实退出结果？

## 背景与执行事实

FE 的心跳、清单、内存与生命周期调用可能先后取得同一控制连接。首个请求的执行位置能影响后续所有请求。只把心跳循环移到另一个线程池，仍会让它等待数据侧拨号或驱动套接字。另一方面，清理一个语句可能继续发起远端操作或析构整条结果管线，不能占住协调线程。

| 位置 | 独有的事实 | 可以重建的内容 |
|---|---|---|
| FE 成员管理 | 已接受的公告、当前进程与原绑定的替换证据 | 从已发布目标重建心跳与清单读取，清单从首页重读 |
| BE 公告 | 就绪与停止、目的地的下一拍和仍在执行的解析 | 到原定节拍重建单个发送循环 |
| FE 回收 | 原命令、原观察和已分离工作的实际退出 | 允许交接一次等待，不能重做业务调用 |

## 考虑过的选项

- **采用独立调度队列和单写者。** Databend 将超时管理与查询执行分开，RisingWave 用事件循环推进 barrier。这里采用相同的分工。NovaRocks 还要驱动多个共享连接，采用 Tokio 多线程调度器按可用并行度选取线程数的惯例。没有负载数据支持照搬 Databend 计时服务的固定线程数。
- **设计否决，沿用首次调用者的运行时。** 可以少建线程，但数据执行停顿能阻断独立心跳。为每个跟随者单独拨号还会破坏同代结果共享。
- **设计否决，只统计未结束的作业数。** 整体计数便于等待，却不能按原身份取回 panic 和返回值，也不能在移交等待后据此确认原件已退出。
- **成本否决，为每个服务复制调度账本。** 可逐项预付和审计，但需重复预约、结算和退出路径。进程服务只需要唯一的登记者和可收取的结果。对 Tonic 的内部任务也不增设逐项业务退出证明。

## 裁决

1. **角色持有执行资源。** Server 在同步入口为每个角色安装独立的协调运行时。省略线程配置或填零使用可用并行度，系统无法报告时使用一个线程。正数直接覆盖。BE 的 Control 监听和节点执行物化、节点执行清理、建立清理及生命周期线程数仍由原入口配置决定。
2. **先裁决，再停止。** 业务层先记录首因、期限与外部效果。资源层只负责停止位、等待者与单向传播。协调库依赖资源契约和 Tokio，不能依赖 FE、Worker 或旧控制调度器。JobScope 独占登记和收取，按 Tokio 作业 ID 找回业务身份。关闭拒绝新增并通知子作业。取消等待、超时和 Drop 均不能代替退出。异常析构把整个原集合交给预置的持有者。
3. **按连接代发布。** 控制连接的唯一首拨、驱动和同代重连都使用协调运行时。主拨在发布前撤回或耗尽自身期限，跟随者可在自己的原期限内重选，重选本身不算心跳失败。真实拨号失败和本地主拨 panic 分别向同代报告，不能轮流重试。换代与关闭阻止迟到发布。长订阅仍独立于短观察。
4. **按事实决定重建。** FE 由 Membership 串行更改成员事实。读者只消费完整快照，按读取时间排除过期地址，不能改写原绑定。旧读循环的迟到结果不能覆盖新目标。失去成员管理触发进程停止。可重建的读循环分别等一个观察周期再启动。BE 逐目的地监督公告，排空期继续发送，原解析退出前不得重复解析。进入关闭后停止重建。没有生产者的阶段统计从管理投影移除，workers 使用版本 5，cluster 保持版本 7。
5. **沿原期限收尾。** FE 停止准入，等原工作和最后的观察交接，收束回收器与拓扑，再等 Apply 和出站连接。回收工作在原数据运行时执行和析构，协调侧只收取结果。BE 排空后依次停止公告、双监听、Worker 和管理服务，扫描退出另行检查。启动回滚和正常关闭均服从未完成角色中最早的最终期限。运行时只用剩余时间。仍有分离工作或到期未退原件时保留其执行资源到进程退出。

## 接受的妥协（诚实记录）

独立调度仍然竞争 CPU。大核机器上的线程和栈会增加。成员快照发布需要复制状态。阻塞解析及已开始的清理可能超过单次等待期限。保留这些原件会占用资源，换来避免重复提交、误报退出和污染新一代连接。

## 何时重新评估

- 若观察到队列积压、常驻线程或栈空间成为瓶颈，按实测负载复核默认线程数和准入需求。若出现不能定位的资源耗尽，再评估额外的预约账本。
- 迁移 Worker 执行器与 Exchange 时分别核对节点执行和数据传输的停止责任。迁移逻辑执行时复核命令保管及数据通道的首拨、后台驱动和重连。当前这些数据侧工作仍在原执行位置。
- 调整依赖分层时维持角色向中立协调库的单向依赖。待最后一个 WorkScope 调用者、控制调度器及其账本退出后，再决定完整替代 [ADR-0211](ADR-0211-deterministic-control-runtime-and-task-ownership.md)。原协议结算、保管和保留规则继续有效。
