---
id: ADR-0376
title: "Bind aggregate callbacks by logical position"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
date: 2026-12-23
provenance:
  - "discussion: 2026-12-23 distributed reduction callbacks and state transport"
code-anchors:
  - "novarocks/execution/physical-plan/src/expression.rs (AggregateBinding::argument_scope)"
  - "novarocks/scalar/functions/src/aggregate_call.rs (AggregateCallContract)"
  - "novarocks/scalar/aggregate-functions/src/aggregate_reduce.rs (Kernel::apply)"
  - "novarocks/execution/kernel/src/exec/operators/aggregate_callbacks.rs (with_callbacks)"
---

## 问题

聚合从原行更新切换到部分状态合并时，如何让每个阶段都能认出自己要调用的函数体，并且只读本阶段可用的输入？

## 背景与执行事实

`reduce_agg` 的第三个参数把当前状态和输入值合成新状态，第四个参数合并两个部分状态。输入和状态同型时，两份函数的类型可以完全相同。以平方和为例，分片已经各自算出了 4 和 9，合并时若再次对右值求平方，结果就会从 13 变成 85。

| 执行位置 | 实际值列 | 函数体及调用时机 |
|---|---|---|
| Single、Partial | 输入 T、初值 S | 每行通过 FILTER 和两列的 NULL 筛选后，按原参数序号 2 更新 |
| Intermediate、Final | 一个可空的 S | 空目标直接接管首个非空来源，随后按原参数序号 3 合并 |
| 窗口 | 输入 T、初值 S | 按帧次序调用更新体，当前帧完成后读结果 |

序号从零开始。两份函数体都随物理计划发送。Exchange 只传状态值。Trino 484 的 `ReduceAggregationFunction` 也分别接收输入函数和合并函数，以原生类型或 Slice 保管状态。

## 考虑过的选项

- **把回调当普通值列（设计否决）**。这能沿用逐列求值的接口，但执行时只有聚合内核知道本次调用的左状态。预先求值也会触发本应跳过的回调错误。
- **按函数类型重新找回调（设计否决）**。可以减少位置元数据，却无法区分同型的两份函数体。
- **按原逻辑位置绑定表达式根（采用）**。保留原重载和词法作用域，每个阶段独立投影真实值列。算子提供表达式实例，聚合内核决定是否调用。
- **跨组批量执行回调（待评估）**。有机会摊薄单行求值成本，需要同时保留组内依赖、原错误顺序和等待恢复位置。

## 裁决

1. **原逻辑位置**。用 `RootScope::AggregateCallback` 保留原序号。检查参数类型、结果类型和所处位置。回调只访问自己的形参与体内可用的值，禁止通过状态列读取原行。
2. **按阶段取值**。`AggregateCallContract` 分开逻辑元数、更新值列和排序列。LocalCompiler 保留回调根。执行端按同一安装准备分组与窗口。
3. **参与和载荷分离**。空组写出 NULL。原生数值与布尔回调返回 NULL 时立即失败。Slice 可以在下一次回调恢复，写出仍为空时失败，避免接收端将它当成空组。
4. **一次求值**。状态块增长完成后再处理输入。窗口测量输出时保留已算出的帧状态，输出阶段读取同一份结果。回调的行错误和取消沿原表达式调用返回。

## 接受的妥协（诚实记录）

每个阶段携带完整的回调签名与两份体，即使该阶段只运行其中之一。逐行调用需要构造参数位置与临时数组。窗口按不同帧保留已参与的状态，宽字符串和大量不同帧会增加内存占用。这样能复用原表达式执行器并避免重复调用。引擎无法证明任意用户函数满足结合律、交换律或初值条件，分片变化可能改变不满足条件的归约结果。

## 何时重新评估

当实际查询剖析显示单行回调的参数构造占主要开销时，评估不同组之间的批处理。若大分区的主要内存开销来自保留帧状态，优先评估按输出页推进的窗口接口，同时验证首错和每个帧的调用次数。
