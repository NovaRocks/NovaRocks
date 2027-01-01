---
id: ADR-0399
title: "Let the execution writer own split assignment"
domain: [distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0480
    scope: "Rule 3 only. Placing the last build scan ahead of a source is one more event."
    link: "ADR-0480-order-scans-by-withholding-their-splits.md"
partially-supersedes:
  - id: ADR-0370
    scope: "Only the sentence of decision 4 about a panicking fetch loop, whose originals were kept by the reaper and whose source close was recorded as unproven. Every other rule of decision 4 stays."
    link: "ADR-0370-run-each-logical-execution-with-one-writer.md"
related:
  - "ADR-0390-place-splits-by-outstanding-weight-and-seal-targets-independently.md"
  - "ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md"
  - "ADR-0317-own-coordinator-executors-by-responsibility.md"
  - "ADR-0347-share-equality-indexes-per-scan-and-pace-split-delivery-by-queue-progress.md"
date: 2026-12-25
provenance:
  - "discussion: 2026-12-25 per-source split fetching, assignment ownership and source closure"
  - "reference: Trino 2162c006a71, EventDrivenFaultTolerantQueryScheduler, ConnectorAwareSplitSource, IcebergExecutorModule"
code-anchors:
  - "novarocks/server/coordinator/src/coordination/writer/splits.rs (SplitSupply)"
  - "novarocks/server/coordinator/src/coordination/writer/split_turn.rs (SplitTurn::step)"
  - "novarocks/server/coordinator/src/query_execution/split_assignment/source.rs (OwnedSource::fetch, OwnedSource::close)"
  - "novarocks/server/coordinator/src/query_execution/connector_domain/update.rs (SplitUpdateSource)"
  - "novarocks/server/coordinator/src/coordination/supervision/takeover.rs (run)"
---

## 问题

FE 从多个扫描源取 Split 时，谁决定下一次取批、选址和关源，怎样让一个慢源不拖住其他源，也不拖住取消？

## 背景与执行事实

| 事实 | 对设计的影响 |
|---|---|
| Connector 的取批、打开和关闭可能同步阻塞，也可能返回“未就绪”并在以后唤醒 | 不能在协调线程上调用，要有自己的线程。唤醒可能早于“未就绪”的结果 |
| 单个 Split 的描述可达几十 MiB，例如很长的删除文件清单 | 编码不能放在推进核心的线程上，等待发送的 Split 也不宜长期持有编好的消息 |
| 更新能否发出、Task 是否还要数据，由 attempt 核心判断 | 分配状态放在别处，就要再搬运一次进展、接纳和结论 |
| 末批数据交出后，源的关闭仍可能失败 | 关闭在前，查询才能在使用这批数据之前得知失败 |

## 考虑过的选项

- **写者持有分配状态，每个源一个作业，采用。** 分配与核心同在一处，直接传值。Trino 的 `EventDrivenFaultTolerantQueryScheduler` 同样让每个源各有一批在途，结果交回同一个事件循环。
- **独立的分配任务，设计否决。** 进展和结论要经过两边共用的投递台，停止与失败都有两份状态，先后次序要靠通知补齐。
- **一段执行共用一个取批作业，设计否决。** 任何一个源的慢调用都会挡住其他源的取批、关闭和首批等待。
- **给并发作业设总数上限，设计否决。** 作业不多于扫描数。慢源占满名额时，其他源又会被挡住。Trino 的 Iceberg 插件用无上限的缓存线程池取 Split。
- **在取批作业里直接编码，设计否决。** 序号要到选址后才有，等待中的 Split 还会各持有一份几十 MiB 的消息。
- **证明后台读取已经退出，设计否决。** 作业 panic 时要一直保管源对象，甚至留到进程结束。同类系统接受对象析构即放弃后台读取。

## 裁决

1. **分配状态归写者。** 选址、编号、窗口、封口和空闲的源对象都在这段执行的写者里。写者不调用 Connector，也不编码。选址规则仍按 [ADR-0390](ADR-0390-place-splits-by-outstanding-weight-and-seal-targets-independently.md)。
2. **每个源同时最多一个作业。** 延迟打开和取批共用这个位置。源对象随作业移动，空闲时在写者手里，运行时在作业手里，因此只有一个持有者。不同的源互不等待，也不设总数上限。作业仍在 [ADR-0317](ADR-0317-own-coordinator-executors-by-responsibility.md) 规定的 connector-io 线程池里运行。
3. **只由事件推进。** 源的唤醒、动态过滤的接纳、进展和首批等待的期限会让写者再看一次，没有周期检查。唤醒带作业编号，先于“未就绪”的结果到达时也要记住。
4. **取批量长度，发送才编码。** 取批作业量出每个 Split 的编码长度，写者据此截取更新，发送作业在连接就绪后编码。重放沿用第一次编好的同一份消息。
5. **末批在关闭成功后交出。** 取到末批的作业接着关源。关闭失败时整批不交出，查询以关闭错误失败。取批失败时，先报告首因再关源。
6. **不再需要的扫描立即关源。** 所有目标都不再需要一个扫描时，写者关闭它的源并丢弃余下的 Split。此时取批或关闭出错只写日志，因为需要的数据已经齐了。
7. **停止之后只关不取。** 核心不再允许分配时，空闲的源各起一个关闭作业，在途作业返回后关闭自己的源。语句结论不等待在途调用。写者失效时，监督层按同一规则收取作业并关闭其余的源，不读失效的核心。
8. **作业返回即已退出。** 作业 panic 时查询以内部失败结束，源对象随之析构，关闭记为没有发生。回收器不再为它保管原件。其余作业失败的规则仍按 [ADR-0370](ADR-0370-run-each-logical-execution-with-one-writer.md) 裁决 4。

## 接受的妥协（诚实记录）

选址在协调线程上执行，它的计算量随批大小和目标数的乘积增长。每个 Split 要编码两次，一次只为量长度。并发的 Connector 调用数随扫描数增长，一条扫描很多表的语句会占用同样多的线程。作业 panic 时，Connector 内部还没结束的读取只能随对象析构而放弃。提前关源时的错误只能从日志里看到。

## 何时重新评估

- 若大规模集群上选址明显推迟心跳、取消或回执，按实测时间改进选址结构，再考虑移出协调线程。
- 若量长度的重复编码在规划或取批耗时中占比明显，评估由 Connector 直接给出编码长度。
- 若扫描很多的语句让线程数成为实际压力，优先让 Connector 改用异步取批，再考虑限制并发。
