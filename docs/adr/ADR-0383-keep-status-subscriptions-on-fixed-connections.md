---
id: ADR-0383
title: "Keep status subscriptions on fixed connections without a stream limit"
domain: [distributed-query-lifecycle, runtime-role]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0350
    scope: "Default keepalive values in decision 3 and subscription expansion in decision 4. Keep liveness per node execution, grouped connections, withdrawable waits and the pre-submission check."
    link: "ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md"
  - id: ADR-0360
    scope: "Only the clause in decision 2 that lets a long subscription take a returned stream position first. Keep runtime placement and dial ownership."
    link: "ADR-0360-own-rpc-dials-in-the-pool-and-clean-up-dispatched-nodes.md"
related:
  - "ADR-0315-resume-task-observation-by-source-revision.md"
  - "ADR-0328-isolate-frontend-control-sends-and-observation-connections.md"
  - "ADR-0379-own-remote-operations-and-node-closure-in-the-attempt.md"
date: 2026-12-24
provenance:
  - "discussion: 2026-12-23 fixed subscription connections, stream limits and keepalive"
  - "reference: RisingWave 1853d7333572, Trino 2162c006a717, Impala d757d3dfe5"
code-anchors:
  - "novarocks/rpc/transport/src/rpc_lane.rs (bypasses_local_streams, coordinator_lane_connections, H2_SUBSCRIPTION_CONNECTION_WINDOW)"
  - "novarocks/rpc/coordinator/src/data_runtime.rs (LanePool::select_slot)"
  - "novarocks/rpc/coordinator/src/transport/dial.rs (dial)"
  - "novarocks/rpc/worker/src/rpc_server.rs (max_concurrent_streams)"
  - "novarocks/rpc/codec/src/rpc.rs (SUBSCRIPTION_KEEPALIVE_INTERVAL, SUBSCRIPTION_KEEPALIVE_TIMEOUT)"
---

## 问题

FE 对一台 BE 的长状态订阅该用多少条连接？要不要限制每条连接上的流数？坏连接要多快断开，查询才来得及恢复？

## 背景与执行事实

一次查询执行在一台 BE 上只有一条状态订阅，从创建持续到关闭。订阅数由已准入的查询决定，每条都对应 BE 上一份已经接管的节点执行。限制单条连接上的流数不会减少订阅，只会让新订阅等待，或者多建连接。

Data 端点上的并发由不同的一方限制：

| 调用 | 谁限制并发 |
|---|---|
| 长状态订阅和三个短观察 | 已准入的查询及其 Task。连接上不设上限 |
| Root 结果、普通 Apply、catalog prune | FE 按连接发放的本地流位 |
| Exchange 与运行时过滤器 | 发送方 BE 按连接发放的本地流位 |

Control 端点不同。生命周期控制只有一条连接，也不占本地流位，靠监听器声明的上限约束。HTTP/2 在建连时声明流上限，这时 BE 还不知道连接属于哪条通路，所以只能按监听器区分。

连接窗口有两个作用。它限制同一连接上所有流合计的未读字节，h2 还用它的一半限制未读小帧的总开销，超出就断开整条连接。写者处理得慢时，未读的帧会留在 HTTP/2 层。窗口太小，少数停读的订阅就会挡住同一连接上的其他查询，或者让它们一起断线。

FE 判断订阅失败与 HTTP/2 判断连接已坏，是两个独立的计时。前者决定何时放弃查询，后者决定坏连接何时离开连接池。

## 考虑过的选项

- **每连接限流，占满后按需扩展连接。设计否决。** 断一条连接影响的订阅较少。代价是选路、等空位、扩展和空闲回收都要专门维护，而订阅总数并没有因此受限。
- **每连接限流，提高固定连接数。设计否决。** 连接数可以预算，但长流不归还位置，换一个数值仍会占满。ADR-0350 正是因此否决了固定连接数。这个理由只在每条连接有流上限时成立。
- **固定连接数，不设流上限。采纳。** 长订阅与其他通路共用选路和建连。RisingWave 的 meta 对每台 compute 只用一条控制流连接，服务端不设流上限。Trino 把服务端上限调到 32768，实际不靠它限制并发。
- **改成 Trino 式长轮询。成本否决。** 每轮归还位置，但要重做续接协议，请求数也会增加。
- **每台 BE 一条多路复用的状态流。待评估。** 连接、流和书签都最少。代价是重做代次、续接和放弃判断，一条流会影响这台 BE 上的所有查询。
- **订阅静默时直接换掉连接。设计否决。** 恢复更快，但单条流静默不能证明连接已坏。一份卡住的节点执行会反复换掉健康的连接。
- **保活沿用 60 秒间隔加 60 秒超时。设计否决。** 这组值参考 RisingWave，没有对照 FE 默认 60 秒的放弃窗口。连接全部失联时，查询会先于保活失败。

## 裁决

1. **连接数固定，轮流分配。** 每个对端进程的长订阅使用 4 条连接，与 Root 结果相同。用多条是为了减少断一条连接波及的查询，4 不是容量上限。选路不看连接上已有多少流，连接也不随流数增减。
2. **观察调用不受每连接流数限制。** 长订阅和短观察不占本地流位，Data 监听器不声明流上限。Control 监听器继续声明 128。新增 Data 方法时，须先说明由谁限制它的并发，不能依赖对端声明的上限。
3. **连接窗口不得成为多条订阅共用的瓶颈。** 长订阅连接的接收连接窗口取协议最大值 2³¹−1，每条流的窗口保持 256 KiB。放开流数和放开连接窗口必须同时成立，不能只保留其中一项。
4. **坏连接要在 FE 放弃之前断开。** 保活间隔加超时必须小于 `query.remote-task.max-error-duration` 的默认值，并留出重连时间。两端共用一组值，各 20 秒。20 秒超时是 hyper 和 gRPC 的默认值。保活只用来识别坏连接，订阅是否存活仍按节点执行判断。

## 接受的妥协（诚实记录）

- 默认并发下，一条连接可能承载约 250 条订阅，断开后它们要一起重连。按 128 条限流时影响更小。
- 所有订阅同时停读并积满时，FE 的未读字节可达“流数 × 256 KiB”，1000 条约 250 MiB。正常的状态变化和每秒一次的书签远小于这个量。
- BE 入口对短观察没有并发门，突发时会同时处理更多请求。
- BE 仍限制一条连接上尚未接受就被重置的流。流更集中后，BE 停顿时大量取消更容易断开整条连接，订阅随后按原规则重连。
- 对端停顿超过 40 秒就会断线重连。保活常量由两端的监听器共用，BE 之间的连接也会更频繁地探测。
- 把 `query.remote-task.max-error-duration` 调到 40 秒以下时，第 4 条不再成立，连接失联可能来不及恢复。
- Control 监听器的 128 沿用原值，本条没有复核它的依据。

## 何时重新评估

- 运行数据显示书签帧或处理它们的 CPU 开销明显时，比较每台 BE 一条多路复用的状态流和长轮询。
- 断开一条连接后的集中重连造成可见延迟时，复核连接数。
- FE 观测到未读状态数据占用大量内存时，复核流窗口和写者停顿的原因。
- 默认放弃窗口或保活任一数值改变时，重新核对第 4 条的先后关系。
- Control 上的并发调用接近 128，或出现排队时，复核该上限。
