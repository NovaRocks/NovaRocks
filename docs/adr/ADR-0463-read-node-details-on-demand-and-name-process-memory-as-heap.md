---
id: ADR-0463
title: "Read node details on demand and name process memory as heap"
domain: [runtime-role, distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0452
    scope: "Only the clause in decision 9 that answers 501 for a node's status page and lets every monitor response skip query authorization. The thread page still answers 501."
    link: "ADR-0452-report-statement-progress-and-usage-from-the-original-statement.md"
related: [ADR-0334, ADR-0341, ADR-0345, ADR-0432, ADR-0452, ADR-0462]
date: 2026-12-30
provenance:
  - "discussion: 2026-12-30, node details in the Trino web UI"
  - "reference: Trino 484, commit e2d50bb733e193607c44be84ad80ce2430ba1d01"
code-anchors:
  - "novarocks/server/coordinator/src/server/web_ui/node.rs (status)"
  - "novarocks/server/process/src/node_reading.rs (node_reader)"
  - "novarocks/rpc/worker/src/worker_memory_info.rs (node_status)"
  - "novarocks/query/statements/src/session_control.rs (QueryControlService::visible_executions)"
---

## 问题

原版网页的节点页要显示处理器、CPU、JVM 内存和内存池。NovaRocks 没有 JVM。这些读数由谁提供，没有对应物的字段怎样填写，谁能看到节点上的查询？

## 背景与执行事实

| 事实 | 保管者 | 取得方式 |
|---|---|---|
| 处理器、运行时长、CPU、常驻内存 | 各节点进程 | 只有进程自己能读 |
| Worker 的分配器读数 | 内存压力监督的采样周期 | 读最近一次发布的样本。只有该周期推进分配器统计 |
| 内存池总量与逐查询占用 | FE 的集群内存管理 | 每秒采样一次，见 [ADR-0341](ADR-0341-arbitrate-cluster-memory-on-the-original-query.md) |
| 执行编号属于哪条客户端查询 | 原语句的登记 | 活动执行的详情 |

原版页面每秒请求一次节点状态。请求失败时整页只剩错误，已经能提供的处理器和内存池也看不到。它把 JSON 的 null 画成 0，字段不存在时显示为未知。线程快照只在用户点击时请求。

## 考虑过的选项

- **继续返回 501（设计否决）。** 不会让人误读标签，但整页不可用，还会持续弹出错误。
- **把读数加进心跳或内存采样（成本否决）。** 不需要新方法，但所有集群每秒都要付出这份开销，而这一页很少有人打开。
- **把内存字段填 0（设计否决）。** 页面能打开，却显示没有测量过的数值。
- **浏览器直接访问 Worker（设计否决）。** Worker 没有界面登录，也不一定能从浏览器访问。
- **打开页面时由 FE 读取一次，用进程内存填写堆字段（采纳）。** Trino 484 的 Coordinator 同样在请求时转发到 Worker 的 `/v1/status`。

## 裁决

1. **按需读取。** `GetNodeStatus` 是 Control 上的单次限时调用，只有 FE 可以发起，绑定到目标进程的身份。没有页面打开时不发生调用。FE 读自己时不经过网络。
2. **堆字段表示进程内存。** `heapAvailable` 是进程内存上限，`heapUsed` 是分配器的常驻字节，`nonHeapUsed` 是其余常驻内存。部署指南写明这个含义。
3. **不知道就省略。** 读不到的 CPU、内存和内存池不出现在响应里，不用 0 或 null 代替。
4. **CPU 是两次读取之间的平均值。** 与 JVM 的读数一致。进程和整机使用同一段时间，都按全部可用处理器折算为 0 到 1。
5. **逐查询占用按查询权限过滤。** 规则与查询列表相同，同一条语句的多段执行合并为一行。看不到的查询仍计入总量。
6. **线程快照仍返回 501。** 空列表会让人以为节点没有线程。

## 接受的妥协（诚实记录）

页面标签写着 Heap，内容却是进程内存，只看页面不看指南的人可能误解。

第 5 条比 Trino 484 严格，484 向所有登录者显示节点上的查询 ID。这里过滤，是因为查询列表已经按权限隐藏它们。代价是各行之和可以小于总量，查看者会知道有别的查询在占用内存。

执行详情因内存不足被放弃的查询，也只计入总量。多个查看者共用同一个 CPU 基线，读取越密，每次覆盖的时间越短。整机 CPU 在容器中反映宿主机。

## 何时重新评估

- 若需要节点指标的历史曲线，应使用指标系统，不扩展这个调用。
- 若接入本机线程或任务诊断，重新裁决第 6 条。
- 若 CPU 基线被密集读取影响判断，改为由节点按固定周期采样。
