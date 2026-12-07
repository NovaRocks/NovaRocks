---
id: ADR-0306
title: "Exchange consumers decode retained units and publish ordered input prefixes"
domain: [pipeline-execution]
status: active
supersedes: []
superseded-by: null
partially-supersedes: [ADR-0209]
partially-superseded-by: [ADR-0308]
date: 2026-12-02
provenance:
  - "discussion: 2026-12-02 receiver-side exchange decoding and coalescing"
code-anchors:
  - "novarocks/execution/kernel/src/runtime/exchange/unit_ingress.rs (ExchangeHandoffObligation)"
  - "novarocks/execution/kernel/src/runtime/exchange/online_unit.rs (decode_retained)"
  - "novarocks/execution/kernel/src/runtime/exchange_slots.rs (ExchangeSlotInstance)"
  - "novarocks/execution/kernel/src/exec/operators/exchange_source.rs (ExchangeSourceOperator)"
---

## 问题

分布式 Exchange 怎样在接收端保管可重放的线路数据，让下游驱动解码和合批，同时保留逐流顺序、严格消费和原 Work 的可推进性？

## 背景与执行事实

| 实体 | 责任 |
|---|---|
| Native Deliver | 核对认证通道、冻结路由、序号、授予及外层长度。唯一接管者准备紧凑的不可变线路 backing。回执发表连续 custody。 |
| `ExchangeSlotInstance` 与原队列 | 分别记录接管、领取、执行边交付和准确 End。每条流由一个消费者负责未交付前缀，其他消费者可领取别的流。领取归还结构位置，重放声明留到交付。 |
| `ExchangeSourceOperator` | 在原 driver 轮次使用冻结 recipe 解码。保留完整行前缀和未交付来源，使用 Task 的行数与字节目标成批。 |
| `ExchangeHandoffObligation` | 在普通执行边接住候选批后提交逐流前缀。直连 Root 还须确认当轮工作区实际退出。写入 summary 的原归约者在接受准确来源的单行记录后完成同类交接。 |

## 考虑过的选项

- **入口同步解码（成本否决）。** 入口可以提前报告内容错误，但争用 Native 处理位，并在消费者需要前持有解码结果。
- **同流并行解码（待评估）。** 它能给单个热流增加 CPU 并行度，也会在队首延迟时积压必须按序交付的结果。
- **等待新输入填满批（设计否决）。** 稀疏输入的首批将取决于下一次远端产出，妨碍已经具备完整行的需求先行路径，包括提前满足 LIMIT。

## 裁决

1. **回执只确认接管。** 保留原 Unit、序号、重放声明和独立 End。首次成功分配并接管数据后可回应。原 recipe 的内容核验在消费处运行，内容失败由原接收 Task 报告。
2. **领取与交付各自线性化。** 领取者独占同流未交付前缀。源算子放入候选的完整 Unit 只在边接住批并通过所需发布检查后前移 handoff。若拆分一个 Unit，则在含最后一行的批成功交付后前移该 Unit。零行遵守同流前驱和已检查的发布条件。
3. **就绪前缀先行。** 普通 source 合并已可读且兼容的输入，需要等待新输入时先交已有行。可整批移交时移动原 Chunk。位置分片以准确来源切批，共享构建器保留实际 backing 责任。
4. **可选授予需要已承诺前缀的真实资金。** 依据冻结布局和原构造的实际分配规则，可以在公布额外授予前为仍可能并存的线路与必要消费出资。已证明的布局包括受支持的定宽输入、WriterResults 的标准 Binary 偏移和 CTE 的 Utf8View 及其准入字典。依据不足时，当前必要输入先由原 Work 按实际布局消费。队列位置、最后别名的退款和真实退出独立结算。
5. **严格关闭来自准确消费。** 真实逐流交付、准确 End 和本地 EOF 核验决定正常耗尽。候选发布失败、撤回或工作区退出未知保留原结论及实际持有人。

## 接受的妥协（诚实记录）

移到消费处的解码占用 driver 的关键路径，格式错误可在成功接管回执之后出现。布局证明保守时可能提前刷短批，减少预取。槽位仍按 Unit 计数，同一 Work 下多接收实例的累计线路字节信用仍需独立裁决。

## 何时重新评估

当某条热流的解码占用有同负载证据显示成为关键路径时，复核同流并行保留顺序与并存峰值的代价。若接收实例之间共享 Work 的累积承诺成为主要制约，在原 Work 中引入跨实例字节信用，再观察并发预取的进展和实际退款。若 Native 与 driver 的成对测量显示 CPU 转移带来退化，先定位受影响的表示、工作轮次或复用路径。
