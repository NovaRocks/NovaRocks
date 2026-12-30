---
id: ADR-0463
title: "Execute row patterns over ordered partitions"
domain: [sql-compiler, execution]
status: active
supersedes: []
superseded-by: null
partially-supersedes: []
date: 2026-12-30
provenance:
  - "discussion: 2026-12-30 TRC-12-36 MATCH_RECOGNIZE in FROM"
related: [ADR-0238, ADR-0239, ADR-0241]
code-anchors:
  - "novarocks/scalar/types/src/row_pattern.rs (RowPattern, RowPatternNavigation, RowPatternRead)"
  - "novarocks/sql/planner/src/analyzer/row_pattern.rs (PatternScope, analyze_row_pattern)"
  - "novarocks/execution/kernel/src/exec/operators/compiled_pattern.rs (RowPatternOperatorFactory)"
---

## 问题

`MATCH_RECOGNIZE` 在一个分区的有序行里找出符合模式的连续几行。条件 `B AS B.price > A.price` 同时读当前行和已经归给 A 的行，读哪一行要到匹配时才知道。现有的窗口算子按固定的帧求值，表达式单元只读一行输入，两者都表达不了这种读取。

## 背景与执行事实

- 窗口已经要求输入按分区散列、按键排序，这套属性可以直接用于模式匹配。
- 表达式单元从端口取列（ADR-0238），宿主决定端口中每一列来自哪里。
- Trino 484 把模式编译成指令，由同一个窗口算子执行，条件里的列按「标签加偏移」取值。

## 考虑过的选项

- **改写成自连接或 lag，否决。** 只适用于定长模式，之后的量词和跳转无法表示。
- **给表达式增加读取其他行的节点，否决。** 求值器要持有分区缓冲和匹配历史，每一种宿主都要处理它。
- **作为窗口函数的一种，否决。** 窗口每行输出一行，这里的输出行数由匹配决定，度量也不是函数调用。
- **独立的关系节点，读取声明为普通列，采用。**

## 裁决

1. **读取是带导航的列。** `A.price` 声明为「读 price，取最近一次归给 A 的行」，每个不同的读取占一个输出列。条件的端口只有这些列，表达式层不需要知道模式。
2. **归类先于条件。** 判断一行能否归给 B 时，B 的最近一行就是这一行，所以 `B.price` 与 `price` 在 B 的条件里同值。条件不成立时撤回归类。
3. **节点只负责匹配。** 输出是匹配首行的输入列加上度量读取，`MEASURES` 的算式放在上面的投影。投影里的错误、裁剪和类型沿用普通查询的规则。
4. **模式保存为后缀步骤的平面列表。** 编解码、校验和执行都不递归。
5. **顺序由输入属性保证。** 分区键散列、分区键加排序键排序，没有分区键时汇总到一个实例。匹配保留分区分布，不承诺输出顺序。外层过滤不下推到匹配之下，它会改变哪些行相邻。
6. **条件报错就是查询报错。** 不把错误当作不匹配。没有尝试过的行不求值。
7. **缓冲只保留当前尝试需要的行。** 起点之前的批次随起点前移释放。

## 接受的妥协（诚实记录）

- 每次失败从起点的下一行重试，最坏情况的条件求值次数是行数乘以模式长度，与 Trino 相同。
- 条件逐行求值，没有按批预先计算只读当前行的部分。
- 分区键必须可排序。MAP 和 JSON 键返回类型错误，Trino 484 对它们报内部错误。
- 物化视图定义拒绝 `MATCH_RECOGNIZE`，增量维护无法从变化的行推出受影响的匹配。

## 何时重新评估

- 测量显示只读当前行的条件逐行求值占主要开销。
- 需要在窗口的帧中使用模式匹配时，考虑两者共用匹配器。
