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
  - "discussion: 2026-12-30 TRC-12-37 alternatives, repetitions and skips"
  - "discussion: 2026-12-30 TRC-12-38 rows per match, exclusion, classifier and match number"
related: [ADR-0238, ADR-0239, ADR-0241]
code-anchors:
  - "novarocks/scalar/types/src/row_pattern.rs (RowPattern, RowPatternOutput, RowPatternSource, RowPatternRead)"
  - "novarocks/sql/planner/src/analyzer/row_pattern.rs (PatternScope, analyze_row_pattern)"
  - "novarocks/execution/kernel/src/exec/operators/compiled_pattern.rs (RowPatternOperatorFactory)"
  - "novarocks/execution/kernel/src/exec/operators/compiled_pattern/matcher.rs (Program, Matcher)"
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
- **用回溯搜索处理分支和量词，否决。** `(A+)+ B` 这样的模式在失败时要试指数多条路径。
- **所有路径按优先次序同时推进，将来无法区分的只留最优先的一条，采用。** 与 Trino 484 相同。

## 裁决

1. **读取是带导航的列。** `A.price` 声明为「读 price，取最近一次归给 A 的行」，每个不同的读取占一个输出列。条件的端口只有这些列，表达式层不需要知道模式。
2. **归类先于条件。** 判断一行能否归给 B 时，B 的最近一行就是这一行，所以 `B.price` 与 `price` 在 B 的条件里同值。条件不成立时撤回归类。
3. **节点只负责匹配。** 输出是返回行的输入列加上度量读取，每个匹配返回一行时取匹配的首行。`MEASURES` 的算式放在上面的投影。投影里的错误、裁剪和类型沿用普通查询的规则。
4. **模式保存为后缀步骤的平面列表。** 编解码、校验和执行都不递归。
5. **顺序由输入属性保证。** 分区键散列、分区键加排序键排序，没有分区键时汇总到一个实例。匹配保留分区分布，不承诺输出顺序。外层过滤不下推到匹配之下，它会改变哪些行相邻。
6. **条件报错就是查询报错。** 不把错误当作不匹配。没有尝试过的行不求值。
7. **缓冲只保留当前尝试需要的行。** 起点之前的批次随起点前移释放。
8. **两条路径何时算相同。** 停在同一处、量词计数相同，且之后的条件要读的行相同，就合并为优先的那一条。读取的行不同则都保留。
9. **一轮重复不占行就结束这个循环。** 循环不会停在原地，这也决定空轮次与继续循环谁优先，以 Trino 484 的实测结果为准。
10. **变量名和匹配序号也是读取。** 它们与输入列一样按导航选行，区别只是值来自匹配过程。之后的条件读变量名时，变量名不同的路径不合并。
11. **逐行输出时度量随行推进。** 每一行只看得到匹配中到它为止的部分，单行输出等同于最后一行看到的结果。被排除的行仍参与读取。
12. **未匹配行的度量是 NULL。** 分析时把度量包在「匹配序号非空」的条件里，常量也不例外，算式不会在这些行上求值。
13. **跳转没有前进就报错。** 目标是匹配首行，或匹配中没有这个变量，都是用户错误，不改成别的起点。

## 接受的妥协（诚实记录）

- 每次失败从起点的下一行重试。带量词的模式在最坏情况下要对每个起点看完整个分区，与 Trino 相同。
- 同时等待的路径都会求值条件，优先级低的路径报错也会使查询失败，与 Trino 484 相同。
- `PERMUTE` 展开为已取变量的集合，路径数随变量个数按指数增长，不设上限，由查询内存和取消约束。
- 条件逐行求值，没有按批预先计算只读当前行的部分。
- 分区键必须可排序。MAP 和 JSON 键返回类型错误，Trino 484 对它们报内部错误。
- 物化视图定义拒绝 `MATCH_RECOGNIZE`，增量维护无法从变化的行推出受影响的匹配。

## 何时重新评估

- 测量显示只读当前行的条件逐行求值占主要开销。
- 需要在窗口的帧中使用模式匹配时，考虑两者共用匹配器。
