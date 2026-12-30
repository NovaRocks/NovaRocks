---
id: ADR-0350
title: "Create participations with tasks and confirm closure independently"
domain: [distributed-query-lifecycle, memory-governance]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0383
    scope: "Default keepalive values in decision 3 and subscription expansion in decision 4. Keep liveness per node execution, grouped connections, withdrawable waits and the pre-submission check."
    link: "ADR-0383-keep-status-subscriptions-on-fixed-connections.md"
  - id: ADR-0396
    scope: "The sealed Root read in rule 5 as a condition of normal Release. Keep the other release conditions and edge withdrawal."
    link: "ADR-0396-retry-root-reads-and-succeed-after-delivering-end.md"
  - id: ADR-0401
    scope: "Only the diagnostic window and the single send of GetFinalNodeExecutionInfo in decision 6. Keep when a node can be read, the shared contribution and independent delivery."
    link: "ADR-0401-collect-final-statistics-in-one-job-per-execution.md"
  - id: ADR-0469
    scope: "Only the part of decision 7 that covers replays by ordering three settings and keeps terminal information for one shared period. Keep local clocks, the call caps, the default windows, the abandonment period and that reads and replays never extend retention."
    link: "ADR-0469-read-task-details-from-the-original-worker-and-split-diagnostic-periods.md"
partially-supersedes:
  - id: ADR-0161
    scope: "Rules 3, 5, 10 and 12 on participation setup, tickets, normal close and retirement evidence. Accepted before installation, domain ordering and actual exit remain active."
    link: "ADR-0161-pure-local-programs-and-supervised-task-lifecycle.md"
  - id: ADR-0211
    scope: "Rules 4 and 10 on ticket history and request retention. Keep original-source settlement, scheduling and actual Work retirement."
    link: "ADR-0211-deterministic-control-runtime-and-task-ownership.md"
  - id: ADR-0227
    scope: "Rules 3 and 5 on batch targets and queue pricing. Preserve effective method limits and bounded response decoding."
    link: "ADR-0227-metadata-listing-and-task-transport-use-real-capacity-boundaries.md"
  - id: ADR-0315
    scope: "Rules 3 and 4 on ordered Quiesce and membership inference. Keep the applied prefix, generation, source revision and response capacity checks."
    link: "ADR-0315-resume-task-observation-by-source-revision.md"
  - id: ADR-0328
    scope: "Fixed long subscription group size and ticket-only cleanup. Preserve separate connections, control progress and original send history."
    link: "ADR-0328-isolate-frontend-control-sends-and-observation-connections.md"
  - id: ADR-0335
    scope: "Rule 5 on ordinary dispatch permits and queues. Retain real resource backpressure, permit settlement and separate cleanup."
    link: "ADR-0335-admit-statements-once-and-release-on-consumption.md"
date: 2026-12-18
provenance:
  - "discussion: 2026-12-17 participation creation, liveness and final information"
related:
  - "ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md" # Rule 7 also applies to FE status subscriptions.
  - "ADR-0370-run-each-logical-execution-with-one-writer.md"
code-anchors:
  - "idl/novarocks/service.proto (ApplyTaskOperationsRequest, GetFinalNodeExecutionInfo)"
  - "novarocks/coordination/attempt/src/core/sends.rs (Core::create, Core::close_part)"
  - "novarocks/coordination/attempt/src/core/observations.rs (Core::drive_observation)"
  - "novarocks/server/coordinator/src/coordination/writer.rs (Writer::step)"
  - "novarocks/server/coordinator/src/task_execution/closing/record.rs (CloseRecord::settle)"
  - "novarocks/coordination/worker-decisions/src/node_execution.rs (NodeExecutionCore::abandonment_deadline, NodeExecutionCore::request_close)"
  - "novarocks/rpc/coordinator/src/data_runtime.rs (LanePool::select_slot)"
---

## 问题

FE 如何在创建、重试和中止并发时，让 BE 只接管一次，区分断流、停止执行与清理完成，并独立交付查询结果和诊断信息？

## 背景与执行事实

FE 根据冻结图确定实际参与的 BE。一次查询执行在一个 Worker 进程上的共享状态称为 NodeExecution，由原查询执行、协调进程和工作进程共同标识。空闲节点没有对应记录。每个 Task 单独接管和安装。接管之后 FE 仍可能失去响应，独立控制连接也可能让中止先于首批抵达。

| 事实 | 谁能确认 | 可以据此做什么 |
|---|---|---|
| 共享创建头生效 | 原 BE | 打开该参与的状态订阅，继续下发创建。每个 Task 仍要单独判断接管结果 |
| 当前代次的覆盖前缀 | FE 按源修订应用 | 用原书签续接。不能从断流、旧代退出或连接 PING 推断 Task 已停止 |
| Release 或 Abort 获确认 | 原 BE 已封闭该参与 | 停止新的接管和重复清理。已在途的执行、观察和析构独立归还 |
| 最终计数 | 原 Task 实际停止 | 按准确身份与停止版本汇总。缺失时保留未知，关闭和任务终态均不能代替计数 |
| RF 信息可读 | BE 封存了该参与的贡献 | 通过短读取得同一份贡献。无需求或确证没有 RF 时无需读取 |

## 考虑过的选项

- **先单独建立、兑换票据并续租，成本否决。** 独立握手使两端可以提前预约位置，但每次启动都要额外通信，取消还要区分票据与已建参与。Trino 在首次更新时创建 Task，也允许先登记中止。本系统在同一参与中共享资源和更新域，因此把共同材料放入首次普通 Apply。
- **固定长连接数，等现有流退出，设计否决。** 连接数容易预算，但长查询可一直占有流位。Trino 的状态长轮询会在一轮完成后归还位置。这里同一参与持续订阅，等待其他查询退出可能使新参与在健康网络上失去观察。提高固定值仍有相同问题。
- **靠连接存活代替参与活性，设计否决。** 复用连接能降低建连成本，同一连接的其他查询也能持续收发数据。它们无法证明本次参与还有接收者。参考 RisingWave 响应流的接收方退出和 Trino 的最后访问回收，在 BE 分别观察订阅与有效访问。
- **关闭时等完停止、诊断与析构，设计否决。** 单份响应便于汇总，但慢析构和可选诊断会消耗业务等待时间。短暂丢包还会把执行结果和诊断可用性混在一起。保留独立回报能让消费者按各自窗口取数。
- **共享头、持续订阅、封闭确认与独立取数，采纳。** 以原操作的真实历史裁决重试和中止。状态流与短读分组，控制连接保留独立推进能力。

## 裁决

1. **共享头随首次创建。** 同版 FE 与 BE 一起切换。普通 Apply 按实际请求和回复字节组批。头与单项不能同行时先单发头，分别核对各项，保留合法部分及协议错误。每次创建引用共享的物理包和该 Task 的部署。BE 接管后编译，按实际扫描节点建立队列，校验目录与通信成员，安装成功后才接受更新。重放原创建保留首次结论。
   每次 Task 更新只做一件事。扫描按连续序号交付，回执取实际入队前缀、封口与需求，队深从状态快照读取。重叠批次只入队新后缀。打开原物理边与撤回指定目的端分别按集合生效，撤回可独立走控制连接。动态过滤保留自身版本。未知结果沿用原操作、冻结载荷和总期限，新变化另发。
2. **按发送历史中止。** 单次未提交或创建被拒只结清该次。早先未知、仍在途和已建立的节点仍对原进程清理。已确证进程替换时单列，心跳过期不能证明替换。创建前收到 Abort 时，目录只保留提前中止决定与首因。此时收到 Release 就返回原决定。无登记时单独收到 Release 则报告未建立，不留记录。
   首次关闭封住新业务。Release 允许已授权的交付退休，Abort 撤销授权。两者共用节点回执，重复或交叉请求返回实际分支、状态及适用的首因。只有仍持有原决定的记录能在过期时给出关闭证明。节点原因不覆盖 Task 首因。每次发送仍按原操作与发送代结算。失效接续和退避见 [ADR-0360](ADR-0360-own-rpc-dials-in-the-pool-and-clean-up-dispatched-nodes.md) 第 4 条。
3. **按参与判断活性。** 沿 ADR-0315 保留代次与已应用前缀。当前有效订阅存续时不放弃。断流后，从失去订阅和最近有效访问中较晚的时刻开始计时。新代接续后旧流的迟到退出不能撤销新代。HTTP/2 保活用于识别坏连接，默认间隔和超时各 60 秒，参考 RisingWave 的传输设置。检测耗时与断流后的放弃期分开。
4. **按实际占用扩展订阅。** 保留每连接的真实流位限制。先复用可用位置，全部占满时按需建连，合并同一代次的并发拨号。就绪后重查空位，实际响应流退出才归还位置，扩展连接空闲后回收。短观察、普通发送和控制仍走原通信类。等待就绪可撤回，提交前有原回报位置，控制存储与实际回复解码检查保留。
5. **分开整图与局部撤回。** 局部关闭只撤回对应目的端的需求。整图条件满足可停止按需尾部。正常 Release 要求原建立已确认、计算成功、严格边完成必要消费、原 Root 读取完成并封口。扫描交付进度用于发送和重放，源关闭与末批的顺序见 [ADR-0271](ADR-0271-iceberg-change-window-facts-and-complete-enumeration.md) 第 5 条。结果取尽与许可结算沿 ADR-0335。追踪到期逐节点保留关闭、替换及未知，本地登记都释放。实际资源仍按 ADR-0340 的归属退出，析构进入既有 Task 生命周期线程池。
6. **独立选定信息。** 延续 ADR-0308 与 ADR-0312 的原语句统计和诊断窗口。每个参与只在有需求、有 RF、关闭已确认且相关 Task 最终计数齐备时发一次共享 GetFinalNodeExecutionInfo，允许状态流已经退出。按同一截止点限制封存等待，慢读取不改变成功结论。EXPLAIN ANALYZE 生成结果后把原读取的退出等待移交给清理方，避免结果发布与终页统计互等。不能证明完整的汇总字段从原始 JSON 省略，终页重放不变。失败和取消立即定稿。历史详情仍保留时，原参与可以在本次清理期限内补入迟到的停止计数。
7. **期限由本地时钟解释。** 创建和头单次最多 15 秒，轻操作 5 秒，沿用方法级调用预算。参照 Trino 的远端错误、失联和任务历史窗口，默认连续无进展与清理重试各 60 秒，BE 无订阅放弃期 120 秒，终态信息保留期 300 秒。配套部署要求较长的重试窗口加最长单次调用小于放弃期，放弃期又小于保留期，以容纳最后一次在途调用。保留期覆盖合法重放跨度，读取与重放不延长它。诊断过期不能抹去仍活跃参与的接管历史。
8. **一次输入推进相关决定。** 三个核心只接收显式时间和被动事实。按受影响的 Task、参与和交换边推进。宿主承接完整决定、原件、等待与退出，[按实际邮箱和批次处理回报](ADR-0370-run-each-logical-execution-with-one-writer.md)。连接背压和真实资源约束继续生效，纯决策不再按 CPU 步数切分。BE 入口明确报告等待队列暂满时，FE 在原操作期限内退避并重发原件。这次拒绝只能证明本次尚未接管，不能消除先前的未知结果。载荷超限、未分类容量错误和 Worker 资源拒绝仍按原失败处理。

## 接受的妥协（诚实记录）

长流集中时，FE 和 BE 会消耗更多连接、描述符及认证资源。取消后的控制回执可以早于执行退出，必须另外观察未决工作。故障时还可能等到连接被识别为失效后才开始放弃计时。快速返回的成功终页可能没有全部统计，迟到信息只补充仍可读取的详情。协议与配置需要成套部署，沿 ADR-0329 保留单次执行，断流恢复不重新执行查询。

## 何时重新评估

- 若测量显示集中订阅的连接建立、认证或空闲回收成为瓶颈，比较多路复用状态源和按需长轮询的代价。
- 若新的部署要求跨版本运行，或实测显示预建参与确实能显著减少重复传输，重新评估握手的往返和状态成本，同时保留先中止与未知重放语义。
- 若故障演练显示连接检测加放弃等待超出业务容忍时间，按真实网络、调度停顿和重放时长复核整组参数。
- 若产品要求终页保证完整统计，须同时提出可接受的额外等待、缺失处理及重放语义，再评估统计交付时点。
