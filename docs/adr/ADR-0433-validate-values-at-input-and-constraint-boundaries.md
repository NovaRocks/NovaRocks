---
id: ADR-0433
title: "Validate values at input and new constraint boundaries"
domain: [pipeline-execution, sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0331
    scope: "Rule 2 only where every batch rechecks the shape and required constraints of already bound arguments. Checking strict positions per overload remains active."
    link: "ADR-0331-separate-byte-layout-admission-row-demand-and-materialization.md"
date: 2026-12-28
provenance:
  - "discussion: 2026-12-28 value checks across scan input, expressions, selected rows, built-in results and write constraints"
code-anchors:
  - "novarocks/scalar/value-arrays/src/hydrate/validation.rs (required_value_check)"
  - "novarocks/scalar/functions/src/evaluation.rs (SelectedRows, SelectedValues)"
  - "novarocks/scalar/functions/src/selected_copy.rs (InterleaveRows)"
  - "novarocks/scalar/functions/src/testkit/output_contract.rs (check_output)"
  - "novarocks/scalar/expression/src/evaluator.rs (CompiledExpressionInstance)"
  - "novarocks/execution/kernel/src/exec/chunk/chunk_impl.rs (Chunk::try_from_source_rows)"
---

## 问题

一批值从外部进入，经过表达式、选行和重排，最后写出。哪一步必须检查它的类型和非空要求，哪一步可以直接使用？

## 背景与执行事实

逻辑类型给出承诺，Arrow 数组只是承载方式。声明为非空的列，可能装在带空位图的数组里，也可能装在字典里，由字典值携带 NULL。因此检查方法取决于类型和编码，检查次数取决于谁第一次负责。

| 数据来自哪里 | 谁先负责 | 之后可以依赖什么 |
|---|---|---|
| Connector 页、远端消息、独立求值的输入 | 接收方或求值入口 | 类型、行数、必填值已在自己的范围内核对 |
| 同一批已有列的子集、重排、重复或拼接 | 产生选行结果的一步 | 类型、编码和空值事实不变，行号来自已核对的选择 |
| 内建函数的成功结果 | 函数实现，由测试保证 | 结果容器构造时已核对长度、类型和行错误的表示 |
| 写入目标、必填字段变严的投影 | 提出新要求的一步 | 只需核对新增的那部分要求 |

常见的浪费有两类。一类是下游重新证明上游已经建立的事实，成本随行数乘以算子数增长。另一类是为一个根检查整批输入，使无关列的坏值影响当前结果。

`SelectedRows` 只能由已核对的 `Selection` 遍历产生，`InterleaveRows` 只能由来源长度核对得到。二者用私有字段保存事实，是传递保证的正例。

## 考虑过的选项

- **每个消费者都重新检查，设计否决。** 能更早发现内部缺陷。但下游无法用检查结果作出别的决定，只能报错，代价由每次查询承担。
- **给数组附加“已验证”标记或跨批缓存，设计否决。** 标记无法区分切片、需求行和新的目标约束，还要另外管理身份与失效。
- **用开关或调试断言保留逐值复查，设计否决。** Velox 把完整校验放在默认关闭的开关后面，Databend 只在调试构建里检查部分表达式输入。NovaRocks 的开发构建承担全部日常测试，留下第二套扫描会让测试走不同的路径。
- **按约束来源各查一次，采用。** Trino 的列式过滤只读取引用的通道和位置。DataFusion 写入时只查输入可空而目标必填的列。两者都说明局部边界足够，不能据此推断整个系统不做检查。

## 裁决

1. **首次负责者检查。** 外部页、线路消息和独立求值入口在自己的范围内核对类型、形状和必填值。收页覆盖整个入口。独立求值只看实际引用的列和需要的行。
2. **先看类型，再看编码。** 逻辑类型不含必填位置时，不扫描任何值。含必填位置时，先用空值计数排除不可能的情况，只对可达范围逐行核对。
3. **取已有行不重查值。** 子集、重排、重复和拼接沿用来源的声明。行号在产生时核对一次，由不可变类型携带。替换或重新计算的列必须走类型化构造。
4. **内建实现负责自己的成功结果。** 结果容器在构造时核对长度、物理类型、行错误的次序和占位值。调用方、表达式根和组批不再逐行复查。任意调用者传入的错误类型、数量或选择仍要拒绝。
5. **只核对新增约束。** 目标比输入更严时，核对变严的位置。输入本来就承诺非空的，不再扫描。
6. **发现违反时就地失败。** 保留原因和原错误路径，不修补值，也不在别处补一套相同的检查。

宿主准入与求值顺序仍由 [ADR-0239](ADR-0239-expression-evaluation-and-host-admission.md) 规定。静态计划由构造者负责语义，见 [ADR-0353](ADR-0353-check-rewrite-semantics-at-plan-construction.md)，本决策把同一原则用于运行时的值。

以下检查不属于重复：访问内存前的下标、初始化、别名和所有权条件，外来中间状态的解码，真实的行错误，资源上限，授权与取消。

## 接受的妥协（诚实记录）

内建函数若错误地产生 NULL，生产环境不再逐批发现，错误值可能继续向下游传播。为此，测试侧的共享断言独立判定每个会承诺非空结果的函数，并自动用非空参数补跑已有样例。测试没有覆盖的输入仍可能漏掉。

独立求值不再检查未引用的列，其他列里的坏值要等真正使用它的步骤才会报告。删掉扫描后，剩余的长循环需要自行观察取消。

## 何时重新评估

- 接入由用户提供的原生函数，或者实现不再随本仓库测试时，为该来源重新设置入口检查。
- 出现一次由内建结果违约造成的错误结果时，先补测试缺口。若测试无法表达这类输入，再考虑生产侧检查及其成本。
- Arrow 或类型系统引入新的编码，使空值计数不能排除 NULL 时，更新第 2 条的判断方法。
