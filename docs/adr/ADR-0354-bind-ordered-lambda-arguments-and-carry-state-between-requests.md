---
id: ADR-0354
title: "Bind ordered lambda arguments and carry state between requests"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
date: 2026-12-19
provenance:
  - "discussion: 2026-12-19 nullable state and ordered collection callbacks"
code-anchors:
  - "novarocks/scalar/types/src/control_flow.rs (HigherOrderLayout)"
  - "novarocks/scalar/expression/src/typing.rs (bind_collection_bodies)"
  - "novarocks/scalar/functions/src/higher_order_kernel/steps.rs (HigherOrderInvocation)"
  - "novarocks/scalar/collection-functions/src/collection_lambda/kernel/reduce.rs (Reduce)"
---

## 问题

当高阶调用接收可空状态和多个回调时，怎样让绑定、简化与逐行求值对同一实参的需求保持一致，并让每次状态更新使用正确的回调？

## 背景与执行事实

[ADR-0272](ADR-0272-collection-lambdas-use-bound-body-requests.md) 规定函数体的请求与词法作用域。
[ADR-0349](ADR-0349-order-collection-inputs-and-map-probes.md) 规定普通集合输入的求值次序。
状态归约引入了可空的普通实参。对于 `reduce(array(T), S, function(S,T,S), function(S,R))`，
空数组仍要把初值交给结果回调。NULL 数组则连初值都不需要。类型相同的两个回调也可能引用不同的外列。

| 位置 | 绑定事实 | 每个父行的需求 |
|---|---|---|
| 0 | 元素类型 T | NULL 时结束该行 |
| 1 | 转换后的初值 S | 数组求值成功且非 NULL 后计算，允许 NULL |
| 2 | 更新 (S,T) → S | 按位置逐个消费元素，包含 NULL |
| 3 | 结果 S → R | 更新正常结束后一次，包含零次更新的情形 |

Trino 484 的 `ArrayReduceFunction` 分别声明 `NEVER_NULL`、`BOXED_NULLABLE` 和两个函数实参。
`SignatureBinder` 用初值和更新结果约束状态变量。INTEGER 初值可以提升为 BIGINT，
但回调显式返回 TINYINT 时不能自动补成要求的 INTEGER。

## 考虑过的选项

- **把回调前的值全部视为严格输入（设计否决）**。这会跳过接收 NULL 初值的结果回调，也会漏掉本应可见的错误。
- **从结果类型或参数个数选择回调（设计否决）**。这些信息不能识别参数引用、捕获和错误所属的使用点。
- **展开元素后分组并行归约（设计否决）**。用户的更新没有结合律保证，下一次调用还依赖本次成败。
- **按原位置交接（采用）**。让已选重载描述各位置的需求，调用者只执行本次请求指定的体。

## 裁决

1. **先确定状态类型**。初值提供候选 S。用更新体的返回类型求共同类型，S 变化时以新形参重新绑定。
   定稿后在初值位置落实转换，再以同一个 S 绑定结果体。可空性必须容纳初值及更新产生的 NULL。
2. **严格性属于重载**。普通值在前，回调在后。重载分别声明严格前缀、首个回调的位置和每个回调的需求。
   FE 静态 NULL 简化和 BE 选行读取同一声明。FE 可折叠体内符合条件的子式，实际调用沿原 BE 宿主执行。
3. **每个体保留原使用点**。同发布计划在控制流与调用语义中传递相同布局。编译按调用和实参位置关联根、捕获和效应。
   每笔请求只接收对应体的结果。行错停止当前父行，外层 TRY、取消和内存拒绝各走原有通道。
4. **状态属于当前调用的父行**。当前状态可以引用上一结果、元素或捕获的存储。按真实引用保留所需存储，
   更新完成后释放不再使用的引用。SQL NULL 可参与下一次更新。分布式聚合的合并规则由聚合作者另定。

## 接受的妥协（诚实记录）

同一父行的每个元素都要经过一次回调交接。长数组的调度开销随元素数增长，
构造新状态时新旧存储也可能同时存活。声明覆盖现有的单体和双体签名，两个回调在参数表中相邻。

## 何时重新评估

- 生产测量显示回调交接占据主要开销时，评估独立父行间的组批，同时保留各行顺序与首错。
- 出现回调与普通实参交错或更多回调的真实签名时，重新评估位置表示与编解码。
- FE 折叠宿主具备按需调用、捕获和资源保管能力时，单独评估确定性高阶调用的整体折叠。
