---
id: ADR-0311
title: "Fund complete Exchange Unit byte ranges"
domain: [pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-superseded-by: [ADR-0337, ADR-0387, ADR-0397]
partially-superseded-by-scope:
  ADR-0387: "Rule 3 for a stopped sender. It drops retained units without custody or route-stop evidence. Normal completion still needs custody."
  ADR-0397: "The Worker table of exact routes and the Stop operation of Register. The node execution owns the receive endpoint, and a stopping sender sends no notice."
partially-supersedes:
  - "ADR-0209 rule 1 (per-Unit position grants)"
  - "ADR-0306-exchange-consumers-publish-ordered-input-prefixes rules 3 and 4 (all-stream handoff ordering and layout-based read-ahead)"
date: 2026-12-07
provenance:
  - "discussion: 2026-12-07 cumulative exchange credit and multi-Unit delivery"
  - "discussion: 2026-12-08 send-buffer scope follows frozen structural waits"
code-anchors:
  - "novarocks/execution/physical-plan/src/wait_graph.rs (add_exchange_input, add_summary_output)"
  - "novarocks/execution/kernel/src/runtime/exchange_slots.rs (ExchangeSlotInstance)"
  - "novarocks/execution/kernel/src/runtime/task/sink.rs (materialize_compiled_sink_for_pipeline)"
  - "novarocks/execution/kernel/src/runtime/task/io/exchange_retained_payload.rs (ExchangeSendBuffer)"
  - "novarocks/execution/kernel/src/runtime/task/io/exchange_stream_sender.rs (ExchangeStreamSender)"
  - "novarocks/task-codec/src/exchange_unit_codec.rs (decode_delivery_request)"
---

## 问题

跨 BE 的 Exchange 如何在同一条消息中发送多项数据，同时限制接收积压、维持控制进展并准确结算原查询内存？

## 背景与执行事实

| 作者 | 事实 |
|---|---|
| Task 发送方 | 按准确流为不可变 Unit 分配连续序号和字节区间。按实际待接管分配计量对应输出缓冲的留存。 |
| 接收实例 | 按 Unit 边界公布累计信用。接管、领取、交付和 End 在各自的实际事件发生时推进。 |
| 原 Work 与消费 driver | Work 在信用公布前准备每个独立线路 backing。driver 在领取后解码和交付，Arrow 引用随实际使用寿命保留 backing。 |
| Native RPC | Deliver 的非空数据批次走数据位。Register 的积压、Stop 与独立 End 走短控制位。Subscribe 的建立占短控制位，响应流按实际寿命计量。Worker 保管准确路由与失败封闭。 |
| 物理计划 | 输入 cut 冻结顺序性质。位置分片逐流有序。普通输入可由多个 driver 独立领取和交付。 |

## 考虑过的选项

- **按 Unit 数授予并预估解码工作量，设计否决。** 相同的项数对应不同的线路存放量，缓存准入会依赖结果构造布局。有界接收在消费前只需付实际线路 backing。
- **立即改为拉取，成本否决。** 拉取同样可以表达字节窗口，但需要反转现有连接、重新定义开边与停止协调。这一改动可以在原推送路径上独立交付完整区间和多项派发。
- **直接引用整条传输消息，设计否决。** 当前 transport bytes 的所有权和对齐不足以证明每项能独立退款和直接被 Arrow 借用。传输层将来给出独占、布局和结算证明时，独立切片可以重新评估。
- **整个 Task 共用一个发送缓冲，设计否决。** 保留支路的接收端等待构建完成时，其发送留存可能占满 S，阻止同一生产者的耦合构建支路发布。按 [ADR-0209](ADR-0209-receiver-authorized-exchange-units-and-shared-wait-graph.md) 的等待图绑定缓冲，保留 [ADR-0286](ADR-0286-retained-cte-output-breaks-structural-waits.md) 冻结的支路独立性。

## 裁决

1. **信用到完整边界。** 积压给出连续 Unit 长度前缀。每个接收实例在原 Work 下准备其新增区间，再公布累计信用。先轮转到放不下的头时保留窗口，已有数据继续领取。空窗可为一个完整队首保底，必要请求确定付不起时沿原 Task 传播 Resource。
2. **窗口和 Work 分别结算。** 窗口包含已授未到及已到未领的线路字节。领取立即归还线路空间。入口按 Unit 复制到独立对齐 backing，消费处借用 IPC 正文，最后一个真实别名退出时结算原 Work。
3. **累计接管和原字节重放。** 正在准备的项核对流、序号、起始偏移和长度。已被连续接管水位覆盖的项可直接返回累计事实。发送方只释放有接管或原路由停止证据的留存义务。
4. **消费顺序归输入计划。** 逐流有序输入由单一当前领取者连续移交，无序输入逐项结清准确领取义务。End 已接管、全部数据已领取并实际交付后，source 实际返回 EOF 才能发表 Consumed。
5. **发送阈值 S 按冻结等待图中的一个耦合域设置。** Task 物化时，普通 sink 的全部 driver 和目的地共用一个输出缓冲，广播扇出也归入该缓冲。耦合 CTE multicast 分支共用根输出缓冲。`ChangeStreamRouter` 的 provider 分支共用该 router 的根输出缓冲。每个保留 multicast 分支和每个独立 Summary 输出各持一个缓冲。保留支路达到自己的 S 时停止新编码，尚未发送的输入由原 `RetainedLane` 以 Arrow 形式保留，按原 Work 计量。

   生产者在开始编码前检查所属缓冲的留存。留存低于 S 时可开始，一次放行覆盖当前发布及整个广播扇出，已开始的发布可以跨过 S。达到 S 时已有数据继续排空，留存回落到低于 S 时唤醒并重检。同一分配的待接管别名只计一次，独立编码的实际分配分别计量。最后一个待接管持有解除时从对应缓冲扣除该分配。实际编码分配的净增量仍由发送方原 Work 预付，最后一个物理别名释放时结算。
6. **控制依方法归类。** 每个准确流的独立 End 与尾批 End 共用状态转移和 FE 开边门。Register 和订阅建立可使用受治理的控制容量。数据及其尾部 End 在实际 Deliver 调用退出前保留原数据资源。

## 接受的妥协（诚实记录）

入口付一次复制，换取独立退款和可验证的对齐布局。窗口只限制接收积压，长期持有的结果仍消耗 Work。Work 容不下线路 backing 与实际解码结果时可能出现类型化资源失败。合法但超过普通窗口的队首仍需保底，消息上限继续决定何时必须分片。

## 何时重新评估

- 固定拓扑下改变 Unit 大小与接收实例数，按有效字节对账 RPC 数、热点流吞吐和 Work 峰后复核 W、S 默认值。若推送在同样预算下持续无法达成进展目标，再评估拉取。
- 传输层能证明每个 Unit 具有可独立结算的对齐所有权时，评估省去入口复制。
- 归并输入需要每个来源先取得队首时，为新的输入模式定义保底及保留策略，复用整项付款、接管和领取状态。
