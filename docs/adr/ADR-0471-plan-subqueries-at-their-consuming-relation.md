---
id: ADR-0471
title: "Plan subqueries at their consuming relation"
domain: [sql-compiler, join-execution]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0250
    scope: "Decision 3 on floating point subquery membership. Arithmetic and ordinary joins remain unchanged."
  - id: ADR-0270
    scope: "Decision 3 on composite subquery membership and the ordering restriction on comparable arrays and rows. Casts and IN lists retain their contracts."
  - id: ADR-0327
    scope: "Decision 4 on the separate floating member operator and the interpretation of membership UNKNOWN. Predicate movement and scan constraints remain in force."
date: 2026-12-30
provenance:
  - "discussion: 2026-12-30 subquery planning and decorrelation"
code-anchors:
  - "novarocks/sql/planner/src/analyzer/subquery.rs (bind_subquery)"
  - "novarocks/sql/planner/src/planner/logical/build/subquery/placement.rs (place)"
  - "novarocks/sql/planner/src/planner/logical/build/decorrelation/consumer.rs (probe)"
  - "novarocks/sql/planner/src/optimizer/rewrite/rules/subquery/consumers.rs (resolve_consumers)"
  - "novarocks/execution/physical-plan/src/join_condition.rs (partition_keys)"
  - "novarocks/execution/kernel/src/exec/hash_table/key_index/prepared.rs (for_membership)"
---

## 问题

同一个子查询出现在过滤、投影、分组、连接条件或聚合参数中时，怎样决定每次计算读取哪些行、比较哪些值，以及分布式执行中哪些行必须相遇？

## 背景与执行事实

设订单金额为 7，历史表中同一客户在时刻 1、3、5 分别写入 5、NULL、7。只查早于订单的历史。
时刻 2、4、6 的三个订单依次得到 IN 为 FALSE、NULL、TRUE，而 EXISTS 都为 TRUE。
仅按金额分发，看到 7 的节点可能看不到同一客户的 NULL。把全表的 NULL 复制给所有客户又会影响没有历史的客户。

| 事实 | 决定者 | 使用位置 |
|---|---|---|
| 名字、权限、可见列顺序、转换和原始外列 | 分析器的 BoundSubquery | 所有分支的准入和分组检查 |
| 一行代表明细、候选对还是分组 | 关系构建的 place 和 plan_join | 在相应算子之前计算所需结果 |
| 过滤是否只接受标记为真或为假 | resolve_consumers | 选择半连接、反连接或保留标记，并固定比较关系 |
| 用什么键保证候选完整 | HashJoinCondition 的 partition_keys | 对两侧提出分发要求，绑定实际输入和检查物理包 |
| 哪些真实候选达成命中 | Task 共享的构建与每行的探测 | 跨页累计命中和顶层空值，最后每个左行至多输出一次 |

## 考虑过的选项

- **为不同位置各生成几份右查询，设计否决。** 独立计算非空、含空和匹配容易组合布尔值，但重复执行易变表达式会让三个事实来自不同的集合，提前去重也会改变限行结果。
- **对所有相关输入先展开再按左行聚合，成本否决。** 能表达逐行恢复，热点键存在大量匹配时，判断一次存在也要产生全部配对。直接标记和按键汇总可以省去这部分工作。
- **先绑定消费位置再消除相关性，采纳。** 沿用 Trino 484 对标量基数、独立集合、相关匹配及过滤改写的区分。沿用 ADR-0448、ADR-0449 和 LATERAL 限行决策的外行身份与补行处理。
- **独立标记只按成员值分区，待评估。** 必须同时向每个接收端证明全局空集与顶层 NULL。现有普通分区没有这两项信息。

## 裁决

1. **原查询先完成。** 每次出现只有一个右输入。按可见列序号组装公共类型，转换并递归解包单字段行。排序、去重、偏移、限行和分组按原层次完成。序号和 AUTO 复用被引用的输出。外连接 ON 在依赖侧补空前计算，单个子查询依赖两侧时报错。内连接在原候选对上消费跨侧条件。
2. **按实际使用定比较。** 先检查原外列，再按仍有效的相关依赖选语义。独立 IN 取值和独立 NOT IN 比较非空值的身份。开启过滤改写时，合格的独立正向过滤使用普通等号，更新目标保留身份比较。相关 IN 对非空值用普通等号。只有顶层空值产生未知候选，内部空值使普通等号得到未知时算未命中。命中优先，空集总是不命中。EXISTS 只看合格行。可禁用优化不改变以上选择。
3. **聚合保留空输入语义。** 等值相关且可共享时按相关键汇总，用真实组存在性恢复各聚合的空输入值，再求上层表达式。普通分组无组和 HAVING 删除的行不补计数。不能共享时用扩行前的左行身份，聚合只消费真实右行和本调用的有效掩码。标量多行在对应外行读取时报告。量词取界保留整行胜者、总行数和非空数，空集先按 ALL 或 ANY 的单位值处理。
4. **分区服从资格。** 可空 NOT IN 的阻断和标记需要全部合格候选。相关等值键划分候选，成员比较用于查找，剩余资格只取 TRUE。没有相关分区键时保留完整构建。无哈希实现的嵌套循环汇集两侧。普通 JOIN 不继承成员专用的复合索引资格。保留侧不得被运行时过滤器提前删除。

## 接受的妥协（诚实记录）

无等值相关键时，完整构建的内存随右集增长。逐实例恢复沿用 UUID 和哈希聚合，可能有大量候选。身份索引命中后，普通比较对浮点和嵌套值还要复核。与 Trino 484 对齐也使 NaN 在投影与直接正向过滤中的结果可能不同。

## 何时重新评估

交换能向每个接收端提供空集及顶层空值事实后，重新评估独立成员分区。若生产数据表明逐实例展开在热点键上占主导，比较范围索引、共享汇总和展开的代价。若参考端的过滤改写资格改变，先重验 NaN、内部 NULL、聚合掩码与外层裁剪的组合。
