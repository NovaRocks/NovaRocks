---
id: ADR-0400
title: "Resolve window definitions before normalizing calls"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
related:
  - "ADR-0364-preserve-grouping-before-pruning-aggregate-order.md"
  - "ADR-0274-window-setup-precedes-tracked-batch-output.md"
date: 2026-12-25
provenance:
  - "discussion: 2026-12-25 shared window definitions, grouping and call-specific order"
  - "reference: Trino 484 StatementAnalyzer.resolveWindowSpecification and NthValueFunction.processRow"
code-anchors:
  - "novarocks/sql/planner/src/analyzer/resolve_expr.rs (analyze_window_definitions, named_window)"
  - "novarocks/sql/planner/src/analysis/mod.rs (normalize_window_for_execution)"
---

## 问题

同一个命名窗口给多个函数使用时，在哪一层解析输入列、判断分组依赖和改变排序方向？

## 背景与执行事实

设窗口按 i 升序，从当前行延伸到分区末尾。三行的 i 分别为 1、2、3。第一行的帧包含三行。`first_value(i)` 可改成反向排序前缀上的 `last_value(i)`，仍得到 1。把同一份反转结果交给 `nth_value(i,1)` 就会得到 3。

窗口定义里的排序键也可能是聚合。分组发生在窗口取值之前。即使只有查询末尾的 ORDER BY 引用了定义，定义里的列名也要在 FROM 的输入上解析。

## 考虑过的选项

- **在每个引用处展开语法树（设计否决）**。未引用的错误定义会漏检，查询末尾的别名可能遮蔽定义中的输入列。
- **在定义上统一优化帧方向（设计否决）**。上面的两种调用需要不同方向，定义本身无法证明等价。
- **按查询解析原始定义，按已选调用决定方向（采用）**。沿用 Trino 484 对直接引用和派生窗口的区分。保留原始帧和顺序，让调用消费各自的副本。

## 裁决

1. 在本层 SELECT 的输入作用域按声明顺序分析所有定义。直接引用保留完整帧。派生窗口只能补充允许的键和帧。子查询和集合分支各有自己的定义表。
2. 已有分组时检查每个定义的分组合法性。只有实际引用的定义能通过其中的聚合引入隐式分组，与内联窗口一致。
3. 每个调用选定重载后，在自己的排序和帧上应用等价变换。命名窗口在分析层完成解析。执行层接收已绑定的参数、顺序和帧，无需查找窗口名。

## 接受的妥协

调用较多时，各自的物理表达式可能重复保存相同的键。仅在被引用定义的排序键中写入聚合时，Trino 484 有一条路径会把聚合当标量并返回内部错误。这里按同形内联查询形成分组，给用户返回有效结果。

## 何时重新评估

如果物理规划提供共享排序或共用帧计算，先证明所有消费者的候选顺序、空值位置和错误可见性一致，再决定可共享的部分。上游修订聚合依赖分析后，用同一组内联和命名查询复核差异。
