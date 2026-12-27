---
id: ADR-0427
title: "Freeze static plans before placing tasks and price actual operations at the RPC boundary"
domain: [crate-boundary, distributed-query-lifecycle]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0144
    scope: "Rule 3 only. Query preparation can depend on plan-codec and its transitive static wire dependencies. Keep the direct RPC and wire dependency ban."
    link: "ADR-0144-application-domains-follow-stable-ownership-seams.md"
related:
  - "ADR-0276-plan-freezing-uses-frontend-planning-memory.md"
  - "ADR-0417-separate-coordination-from-statements-and-worker-execution.md"
date: 2026-12-27
provenance:
  - "discussion: 2026-12-27 static plan encoding and single RPC ownership"
code-anchors:
  - "novarocks/query/statements/src/preparation/package_freeze.rs (map_checked_packages)"
  - "novarocks/execution/plan-codec/src/physical_package_v2/freeze.rs (freeze_fragment_package)"
  - "novarocks/coordination/host/src/split.rs (SplitCodec)"
  - "novarocks/rpc/coordinator/src/split.rs (SplitEncoding)"
---

## 问题

同一段物理计划可以交给多个 Task。哪些字节能在放置前冻结，哪些大小限制必须在选定实例和分配后才判断？

## 背景与执行事实

一个 Fragment 的静态计划、已绑定读和写目标在编译结束时已经确定。Task 的位置、分配、接收者和后续 Split 批次仍会变化。即使 Worker 能接收静态计划，带上本次分配的请求也可能超过传输上限。

| 时点 | 输入与责任 | 失败后果 |
|---|---|---|
| 放置前 | 语句准备方按原编译控制冻结每个 Fragment。计划编码库用进程提供的接收模型预检最终字节 | 保留原取消、分配失败或编码错误，不交付失败的计划 |
| 枚举返回 | 源作业调用注入的 `SplitCodec::measure`，用原 Connector 编码器逐项计长 | 一项失败就不交出整批，成功时保留原末批标志 |
| 放置与发送 | 协调方为各实例选择分配，复用已计长度试算批次。RPC 适配器按选定分配编码并检查真实请求 | 超限的请求不发送，已开展的工作沿原执行收尾 |

## 考虑过的选项

- **通过端口注入整套计划编解码，成本否决。** 这样能让语句包的构建依赖更少，但每个入口都要再次传递接收模型、编译控制与类型化错误。现有计划编码库已封装这些工作。
- **等首次发送再冻结，设计否决。** 这样能把所有编码都放在发送端，却使静态计划错误可能在启动其他实例之后才出现，也会把编译控制的寿命延长到执行期。
- **预先冻结静态计划，按实际操作编码动态部分，采纳。** 每个实例共享同一份静态字节，调度方仍能独立决定批次与重试。

## 裁决

1. **限制编译依赖。** 只局部替代 ADR-0144 第 3 条。`novarocks-query` 可以经 `novarocks-plan-codec` 间接依赖静态计划所需的 `rpc-codec` 和 `proto`。语句包不直接依赖这两个包、RPC 适配器或 Tonic。ADR-0417 的协调层隔离规则继续有效。
2. **保留原编译上下文。** 沿用 ADR-0276 的 FE 规划内存、可失败预留和最后字节引用退出时的计量。准备方交出冻结结果时不申请连接，不占用客户端或内部结果窗口。
3. **按实例决定发送。** 各实例独立保管分配。协调方通过同一个计长接口选择批次，RPC 适配器在本次连接上完成一次调用。每次发送的回报和重试时点仍由原执行处理。

## 接受的妥协（诚实记录）

静态格式改动可能使语句包重新编译。动态 Split 在源作业取得长度，入选后还要编码一次。这样可以在多轮选批时复用长度，同时避免让调度队列长期持有每个 Split 的协议副本。静态预检无法承诺后续每个请求都能发出。

## 何时重新评估

如果需要按 Worker 的协议版本选择静态格式，重新核对冻结时点和共享单位。如果静态协议的构建开销成为可测量的瓶颈，或计划库需要连接和运行时状态，重新评估注入编码端口。若实际剖析显示两次编码占据主要开销，再比较缓存字节的驻留成本。
