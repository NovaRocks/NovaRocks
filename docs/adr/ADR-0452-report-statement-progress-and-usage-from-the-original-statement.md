---
id: ADR-0452
title: "Report statement progress and usage from the original statement"
domain: [distributed-query-lifecycle, runtime-role]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0466
    scope: "Only the clause in decision 9 that answers 501 for a node's status page and lets every monitor response skip query authorization. The thread page still answers 501."
    link: "ADR-0466-read-node-details-on-demand-and-name-process-memory-as-heap.md"
related: [ADR-0312, ADR-0392, ADR-0401, ADR-0406, ADR-0416, ADR-0432, ADR-0446, ADR-0466]
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29, statement phases, cluster statistics and node monitoring for the Trino web UI"
  - "reference: Trino 484, commit e2d50bb733e193607c44be84ad80ce2430ba1d01"
code-anchors:
  - "novarocks/query/statements/src/query_control/client_lifecycle.rs (StatementProgress)"
  - "novarocks/query/statements/src/query_control/client_lifecycle/summary.rs (ClientQueries::summary)"
  - "novarocks/query/statement-context/src/statement_usage.rs (StatementUsageReader::sample)"
  - "novarocks/coordination/host/src/protocol_facts/usage.rs (AttemptUsage)"
  - "novarocks/server/coordinator/src/server/web_ui.rs (monitor_routes)"
---

## 问题

系统表、查询详情、分页响应和集群首页都要回答“这条语句进行到哪一步、用了多少资源”。谁提供这个答案，语句结束、详情被裁剪或报告迟到时，各处的数字怎样保持一致？

## 背景与执行事实

| 事实 | 保管者 | 何时消失 |
|---|---|---|
| 准入、规划段、等待 Worker、启动与结论 | 原语句的登记 | 结算后转为历史，历史按条数和年龄淘汰 |
| Task 的计数、Driver 和内存 | 每次尝试按冻结的 Task 槽保存一份 | 尝试退出时撤下占用，已完成的工作留在语句上 |
| 逐阶段、逐 Task 的详情 | [ADR-0312](ADR-0312-observe-query-details-from-the-original-statement.md) 的可收缩详情 | 内存不足时可以整份放弃 |
| CPU 与物理输入 | [ADR-0416](ADR-0416-accumulate-task-cpu-and-physical-input-on-the-original-statement.md) 的语句计量，资源组配额也读它 | 与原语句同寿命，结算后仍接受迟到用量 |
| 节点资格与核数 | FE 的成员服务 | 公告过期或进程被替换 |

一条语句可以有多个规划段，也可以在规划之后才等 Worker，例如 ANALYZE。等待顺序见 [ADR-0392](ADR-0392-wait-for-workers-before-planning-and-own-each-execution-from-acceptance.md)。

例如一次聚合扫描 100 万行，再由下一阶段从 Exchange 收到 10 万行。三台 BE 上的 Task 分别上报。首页的累计行数在查询结束前后都应是 110 万，不能因为历史被裁剪而变小。

## 考虑过的选项

- **从查询详情汇总首页（设计否决）。** 字段现成，但详情可以被放弃或裁剪，累计值会倒退。逐 Task 遍历还让每次刷新的成本随历史增长。
- **首页另设一套计数器（设计否决）。** 读取简单，但同一份 Task 报告要被接收两次，配额与首页会各算各的。
- **由 BE 上报“Task 完全阻塞”（成本否决）。** Trino 484 的做法。这个结论能由同一份样本中的 Driver 计数得出，多传一个字段还可能与计数不一致。
- **各处各自推断状态（设计否决）。** 系统表、详情和分页原先分别判断，同一时刻可能给出不同答案，写入和刷新还缺少规划耗时。
- **原语句保管一份进展和一份轻量摘要，各处只读（采纳）。** 与 Trino 484 的 `QueryStateMachine` 和集群统计的职责相同。

## 裁决

1. **一份进展记录决定状态。** 状态只由已发生的事件推出，优先次序为结论、成功收尾、Task 已离开 `Planned` 或命令已执行、开始启动、实际等 Worker、进入过规划段、已领取准入名额。获准但尚未领取时仍是 `QUEUED`，与排队时间的终点一致，见 [ADR-0446](ADR-0446-apply-current-worker-memory-at-statement-admission.md)。领取后的分析与读元数据显示 `WAITING_FOR_RESOURCES`，规划后、启动前真正等 Worker 时也显示它。发送或安装 Task 不足以进入 `RUNNING`。状态不参与准入、超时或完成的决定。
2. **规划耗时是各规划段之和。** 首次进入规划段是开始时间，没有规划段的命令以进入执行为准。等 Worker 的时间不计入。
3. **分页记录生成那一刻的状态。** 新的非终页读取当时状态。重放返回原页的字节，不更新其中的状态。
4. **阻塞由 FE 按计数判断。** 一个 Task 有阻塞的 Driver、没有可运行和排队的 Driver，才算完全阻塞。缺少任何一个计数就不成立。语句为 `RUNNING` 且全部未完成 Task 都完全阻塞时，首页计入阻塞。正在读当前 Split 的 Driver 算可运行，读完必定重新分类。这些分类不改变调度。
5. **占用与工作分开。** Driver、内存和阻塞在 Task 终止、停止或尝试退出时撤下。CPU、行数和字节只增加，退出后保留。输入字节是物理输入加内部网络接收，行数包含纯 Exchange 接收。
6. **每条语句只结算一次。** 首次结算时，把摘要中的工作量转入本 FE 进程的累计，同时从活动集合移出。两步在同一把登记锁内完成，一次读取中每条语句只在一侧。之后的迟到用量仍进入 ADR-0416 的语句计量，供配额和诊断使用，不再改变首页。
7. **只在响应时换算。** 跨语句按纳秒和字节以 `u128` 相加，最后取整秒。先按语句取整会丢掉大量短查询的 CPU。
8. **节点按当前成员计。** Worker 数取当前可放置的 BE，核数取服务中的 FE 与仍在成员中的活动或排空 BE 各自最近一次心跳。FE 处于启动或排空时不计入活动 Coordinator。
9. **监控接口只提供汇总。** 五个 `/ui/api` 接口沿用 [ADR-0432](ADR-0432-serve-the-trino-web-ui-from-the-coordinator.md) 的查看者检查，不返回查询 ID、用户或 SQL，因此不做逐条查询授权。读取器未装好时返回 503。节点的状态与线程页返回 501，不用空结果表示不支持。

## 接受的妥协（诚实记录）

`WAITING_FOR_RESOURCES` 同时表示分析、读元数据和等 Worker，只凭状态不能断定缺机器。Trino Gateway 23 只累计 `QUEUED` 和 `RUNNING`，处于其他阶段的查询不在它的计数里。

FE 看到 Task 运行要经过一次上报，状态可能稍晚。失联节点上的 Task 在尝试退出前仍占着 Driver 和内存读数。未收到的工作量不会补进首页。FE 重启后累计从零开始。

首页数字不能与 Trino 484 逐项相等。484 的阻塞查询数几乎总是 0，活动查询的 CPU 逐条四舍五入，结束后逐条截断。两边查询详情中的输入行数都只含扫描阶段，因此小于首页的累计行数。

## 何时重新评估

- 若登记锁内的汇总在大量并发语句下成为可测的瓶颈，改为随语句变化维护合计。
- 若产品需要区分分析、读元数据和等机器，先确定系统表与客户端如何表达，再增加状态。
- 若多个 FE 共同管理一个集群，重新裁决累计的归属和跨进程汇总。
- 若接入节点状态与线程诊断，重新裁决它们的权限和代理方式。
