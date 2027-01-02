---
id: ADR-0386
title: "Enumerate connected join splits in the memo and fix one estimate per input set"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-superseded-by: [ADR-0393, ADR-0500]
date: 2026-12-24
provenance:
  - "discussion: 2026-12-24 Join graph, split enumeration and estimates per input set"
code-anchors:
  - "novarocks/sql/planner/src/optimizer/join_reorder.rs (reorder_joins)"
  - "novarocks/sql/planner/src/optimizer/join_reorder/region.rs (find_regions)"
  - "novarocks/sql/planner/src/optimizer/join_graph.rs (JoinGraph)"
  - "novarocks/sql/planner/src/optimizer/stats/join.rs (estimate_join)"
  - "novarocks/sql/planner/src/optimizer/stats/subset.rs (SubsetEstimate)"
  - "novarocks/sql/planner/src/optimizer/rewrite/rules/eliminate_cross_joins.rs (EliminateCrossJoins)"
---

## 问题

优化器怎样决定一段内连接有哪些可选顺序，同一组输入用不同连法得到不同估值时取哪个数，搜索范围又由什么限定？

## 背景与执行事实

重排由两步组成，两步看到的范围不同。

| 步骤 | 位置 | 展开到哪里 | 是否受 `max_reordered_joins` 限制 |
|---|---|---|---|
| 消除可避免的笛卡尔积 | 逻辑改写 `EliminateCrossJoins` | 穿过笛卡尔积，在外连接、聚合、投影等处停下 | 否 |
| 枚举连接顺序 | 初始 Memo 上的 `reorder_joins` | 在没有连接边的 Join 处也停下，因此每个区域都连通 | 是 |

两步都从 `JoinGraph` 取条件。它把区域内的条件分成下面几类。

| 条件 | 放在哪里 |
|---|---|
| 可以互相替换的普通列等式 | 合成等价类。每个输入先保证自己的同类列相等，每次连接对跨两侧的每一类补一条 |
| 其余安全条件 | 依赖的输入首次到齐的那次连接 |
| 可能报错、可以延后的条件，以及常量条件 | 区域顶部的一个 Filter，按书写顺序执行 |
| 非确定条件、内部断言 | 不移动，所在算子就是区域边界 |

按这样放置条件，一个子集输出哪些行只取决于它包含哪些输入，与最后一次怎样切分无关。原树的中间组没有补过等式，行可能更多，新切分不能引用它。

一次连接的估算只看两侧的统计，所以同一子集的不同切分会给出不同的行数。Memo 的一个组只能保存一个。

## 考虑过的选项

- **沿用第一个切分的估值，设计否决。** PostgreSQL 这样做，并在注释中说明结果取决于先算到哪一对。换一种 FROM 顺序就会得到不同的计划。
- **沿用当前最便宜的树的估值，设计否决。** Trino 484 只保留一棵最优树，可以这样取。NovaRocks 要在登记之后按分布属性比较多种连法，登记时还没有最便宜的树。
- **复用原树的中间组，成本否决。** CockroachDB 复用已有的组，登记前逐个核对条件是否齐全。含 n 个输入的原树只有 n−2 个中间组，全部新建的代价小于这项核对。
- **用次数预算、组数上限或贪心补全限制搜索，设计否决。** 旧枚举器采用过这种办法，哪些顺序可达取决于预算在何处用完。Trino 和 CockroachDB 都只限制区域大小，默认至多 8 个 Join，超出的部分作为一个输入。
- **缺少 NDV 时放弃重排，设计否决。** Trino 484 这样做。Iceberg 表经常没有 NDV，放弃意味着只有收集过统计的表才能换顺序。DuckDB 在没有 NDV 时用过滤前行数代替。
- **穿过投影展开区域，待评估。** 本条没有裁决它，投影目前是边界。

## 裁决

1. **条件只从连接图取得。** 消除和枚举都用 `input_conditions` 与 `split_conditions`，不在别处拼接连接条件。新增一类可移动条件时，先保证同一子集在任何切分下仍输出相同的行。
2. **登记全部连通切分。** 每个无向切分登记一次，左右交换和分布交给现有规则与成本搜索。子集一律新建组，完整区域追加到原根组，原表达式留在首位。
3. **每个子集取最小估值，登记完就固定。** 计价和有据两路各自取最小，列统计跟随各自的切分，并列时逐列合并。更大的子集只读取固定后的结果，因此估值不随 FROM 顺序变化。有据一路只使用两侧都有 NDV 的键，广播资格仍按 [ADR-0377](ADR-0377-qualify-broadcast-by-grounded-build-size.md) 判断。
4. **所有连接算子共用一个估算入口。** 最强的键全额计入，其余依次开 4 次、16 次方根，与 Trino 484 相同。没有任何键具备完整 NDV 时，缺失侧代入两侧过滤前行数中较小的一个，这个数不写回列统计。
5. **搜索范围只由 `max_reordered_joins` 限定。** 默认 8，范围 2 至 62，与 Trino 484 相同，一个 `u64` 可以容纳全部输入。编译期限和取消沿原检查点生效。输入缺少基础行数时，该区域不枚举。
6. **枚举后主动刷新上层。** 属性推导会跳过已有属性的组。根组改变后，按子组与公共表表达式的生产、消费关系刷新所有依赖它的组。

## 接受的妥协（诚实记录）

取最小值时，某个切分估低，整组就跟着估低，并会传给更大的子集。代理 NDV 假设键接近唯一，用年份这类大量重复的列自连接会明显估低。多个键彼此独立时，方根折扣又会估高。

全部切分都进入 Memo，9 个输入以同一个键相连时有 9,330 个。Trino 边枚举边只留一棵树，规划开销更小。用户调大 `max_reordered_joins` 后，星型或同键的大查询可能触发编译期限。

超过上限的查询按原树分段，跨段的顺序不可达，书写顺序仍会影响这类查询。

## 何时重新评估

- 默认范围内的规划耗时在真实查询中成为瓶颈时，比较边枚举边剪枝与完整登记的收益。
- 没有 NDV 的查询因代理值反复选错顺序时，评估用整数列上下界收窄代理值。
- 投影经常把一段连接隔成几个区域时，裁决能否穿过投影展开。
- 中间组数量成为 Memo 的主要开销时，重评复用原中间组及其核对成本。
