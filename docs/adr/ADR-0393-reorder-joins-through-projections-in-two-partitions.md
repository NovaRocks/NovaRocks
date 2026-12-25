---
id: ADR-0393
title: "Reorder joins through projections and keep the written partition beside them"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes: [ADR-0327, ADR-0386]
date: 2026-12-25
provenance:
  - "discussion: 2026-12-24 Where computed columns run after reordering"
  - "discussion: 2026-12-25 Keep the partition with every projection as a boundary"
code-anchors:
  - "novarocks/sql/planner/src/optimizer/join_projection.rs (cross, split_layers, input_steps)"
  - "novarocks/sql/planner/src/optimizer/join_reorder/region.rs (find_regions, PartitionKind)"
  - "novarocks/sql/planner/src/optimizer/join_reorder.rs (Pass::run)"
  - "novarocks/sql/planner/src/optimizer/rewrite/rules/eliminate_cross_joins.rs (EliminateCrossJoins)"
  - "novarocks/sql/planner/src/optimizer/cte_rewrite.rs (collect_cte_counts)"
---

## 问题

视图、派生表或 CTE 里的连接能不能和外面的连接一起换顺序？中间那层投影计算的列，换了顺序以后在哪里算，会不会让原本成功的查询报错？

## 背景与执行事实

视图和派生表展开后，内连接之间会隔着投影。[ADR-0386](ADR-0386-enumerate-connected-join-splits-in-the-memo.md) 把投影当作边界，两侧各自重排，因此视图写法与平铺写法会得到不同的计划。

投影里的一列属于下面三类之一。

| 列 | 例子 | 换顺序时怎样处理 |
|---|---|---|
| 改名 | `o.from_city AS city` | 还原成下层列，没有新的计算 |
| 计算列，只用到连接的一侧 | `100 / o.weight AS r` | 放到那一侧，沿连接继续往下，直到一个输入 |
| 不能移动的列 | `random()`、内部断言、同时用到两侧的表达式 | 整层投影停在原处，连同下面的子树作一个输入 |

计算列提前后，会处理原来在连接中就被淘汰的行。例如重量为 0 的订单没有骑手可匹配，原计划不会算到它，提前计算 `100 / weight` 就会报除零错误。

只留展开后的区域会丢掉一些原有的好顺序。视图的投影原来能在连接后去掉宽列。视图也可能让两张表先连好，凑齐外层连接键所需的列。

## 考虑过的选项

- **计算列等来源到齐时再算，成本否决。** Doris 这样做，能处理用到两侧的计算列。枚举要为每个子集安排表达式，计算列也不能在传输前变窄。它同样会让某些行提前计算，不能避免新增的报错。
- **只穿过不会报错的计算列，设计否决。** 除法、CAST 和整数加法都可能报错，视图里的计算列大多因此成为边界。Trino 484 不作这项检查。
- **只保留展开后的划分，设计否决。** 实现最简单，但会丢掉上面说的那些顺序，查询可能比升级前慢。
- **逐层选择展开哪些投影，待评估。** 能得到更多组合，枚举次数随投影层数成倍增长。Trino 也只有展开和不展开两种。

## 裁决

1. **计算列照 Trino 提前到输入。** 只有从区域内的连接往下展开时才穿过投影。最外层的输出投影仍在连接之后计算。每一项都须确定、没有内部断言，并且只用到连接的一侧，有一项不满足就整层停下。是否可能报错不作条件。
2. **按书写层次逐层执行。** 一个输入上依次是只用原有列的条件、最内层的计算列、到这一层才齐全的条件，再到上一层。条件可以提前，不能落到更上层的计算之后。用户写在两层投影之间的 `weight <> 0` 因此继续保护上层的除法。改动这段次序时，用会除零的数据执行验证。
3. **每个区域根有两种划分。** 一种穿过投影，另一种把投影都当边界，两种都枚举并登记到同一个根组。输入完全相同时只留一种。这样按 ADR-0386 能得到的切分一个不少。
4. **根的估值跨划分取较小者，写回一次。** 计价和有据两路各自取较小值，等价列合并。同一个可能报错的条件在两种划分中都会出现，不能在另一种划分的结果上再乘一次选择率。
5. **缺少行数时继续往下找。** 各种划分都没能枚举，并且其中有因为缺行数的，就从根连接的左右两侧继续划定区域。根连接保留原样。
6. **消除笛卡尔积使用同一套规则。** 它直接替换原树，只在能避免乘积时改写。上层仍要用的列编号消失时，才加一层投影恢复。
7. **只引用一次的 CTE 在改写之前展开。** 引用从主查询数起，遇到引用才进入定义，每个定义只进入一次。没人使用的 CTE 不增加别人的次数。多次引用的 CTE 仍然共享。

裁决 1 部分替代 [ADR-0327](ADR-0327-separate-predicate-movement-from-scan-constraints.md) 的 R3，只放宽内连接之间的投影。过滤条件、等式推导和 runtime filter 仍受 R3 约束。裁决 3 至 5 部分替代 ADR-0386，投影不再总是边界，缺行数时不再放弃整段连接，根的估值不再只来自一种划分。

## 接受的妥协（诚实记录）

**同一条查询可能因计划改变而开始报错。** 统计信息变化就足以触发。用户可以用 `TRY`，在视图里先用同一张表的列过滤坏数据，或把 `join_reordering_strategy` 设为 `NONE`。真正进入结果的坏值在任何策略下都会报错。

用到投影的查询要枚举两次，规划时间随之增加。

只有全部展开和全部不展开两种划分。几层视图中只展开一部分才最好的计划无法得到。

视图中没有人使用、又用到乘积两侧的计算列，会挡住笛卡尔积的消除。列裁剪在这一步之后才运行。

## 何时重新评估

- 用户频繁遇到提前计算带来的报错时，评估让这类投影停在连接之上，或按来源到齐的位置计算。
- 多层视图的查询因只有两种划分而反复得到差的计划时，评估逐层选择。
- 没人使用的计算列挡住真实查询的乘积消除时，评估在消除之前先裁剪一轮列。
- 视图查询的规划耗时成为瓶颈时，比较两次枚举共用子集的收益。
