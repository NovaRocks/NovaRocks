---
id: ADR-0327
title: "Separate predicate movement from scan constraint extraction"
domain: [sql-compiler]
status: active
supersedes: [ADR-0280]
superseded-by: null
partially-superseded-by:
  - ADR-0382
  - ADR-0393
  - id: ADR-0473
    scope: "Decision 4 on the separate floating member operator and the interpretation of membership UNKNOWN. Predicate movement and scan constraints remain in force."
  - id: ADR-0478
    scope: "Rule R5 for the row-count assertion of a scalar subquery whose result nobody reads. Every other rule remains in force."
date: 2026-12-13
provenance:
  - "design: NovaRocks/workflow/specs/2026-12-12-spd-01-trino-error-semantics-and-recursive-domain-extraction-design.md (v2, 7300a436c0cb702046cd9ec71043ff3d873a4f64)"
code-anchors:
  - "novarocks/sql/planner/src/analysis/scalar_effects.rs (ScalarEffects)"
  - "novarocks/sql/planner/src/optimizer/rewrite/rules/predicate_pushdown/mod.rs (can_move_filter)"
  - "novarocks/sql/planner/src/optimizer/cascades_rules/implement.rs (ordinary_hash_condition)"
  - "novarocks/sql/planner/src/planner/physical/runtime_filter_placement.rs (push_probe_down)"
  - "novarocks/sql/planner/src/compiler/completion_predicate.rs (lower_provider_conjunction)"
  - "novarocks/sql/planner/src/compiler/completion_predicate/translation.rs (translate_provider)"
  - "novarocks/sql/planner/src/compiler/delete_absorption.rs (probe_delete_absorption)"
  - "novarocks/connector/types/src/predicate.rs (ValueSet)"
---

## 问题

如果一行不能满足某个必要条件，能否省去这行的其它计算？如果把计算移到更早的位置，哪些原本不需要它的行会开始报错？

## 背景与依据

[SQL-92 文本](https://www.contrib.andrew.cmu.edu/~shadow/sql/sql1992.txt) §3.3.4.4 *Rule evaluation order* 区分规则规定的效果和实现实际执行的先后。算符优先级与括号仍决定表达式的含义。实际是否自左向右计算由实现决定，尤其涉及异常或可提前确定结果的情形。这给优化器留下选择空间。以下错误与校验边界是本引擎在这一区间内的选择。

Trino 484 的 [PredicatePushDown](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/sql/planner/optimizations/PredicatePushDown.java#L909-L1013) 分别判断确定性、失败可能性和条件两侧的引用。[TestJoin](https://github.com/trinodb/trino/blob/484/core/trino-main/src/test/java/io/trino/sql/query/TestJoin.java#L371-L406) 给出未匹配行及等值代换的反例。[DomainTranslator](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/sql/planner/DomainTranslator.java#L355-L425) 将列约束与仍需判断的条件分开。

## 考虑过的选项

- 只读取安全前缀会丢失后续独立条件，也会把查询是否能裁剪交给语法树的分组方式决定。
- 任意交换确定项会把 CAST 推到没有匹配行的输入上，使单侧过滤产生新错误。
- 按用途分别检查提前计算和跳过。读取只需要无漏行的必要条件，去除原检查与元数据删除还需要各自的完整证明。采用此方案。

## 裁决

1. **按原作者查询。** 静态查询复用实际原语配方和安装重载。维持行错误、整次调用 Data、值稳定性、实例状态和可观察动作的独立含义。证据不足时保守保留候选的位置和求值。取消、期限、资源和已知无效绑定沿原编译控制报告。
2. **按规则证明使用点。** 提前求值、移动布尔项、重放和副本求值各有准入条件。CSE 逐个核对拟替换的实际位置，验证目标可见的完整类型、NULL 扩展、守卫与共同物化位置。静态只读类型的实参保留其类型定义。
3. **分别判断确定性与可能失败。** 易变、持有实例状态或有可观察动作的表达式不具备这里的确定性。行错、整次调用 Data 和内部校验均计入可能失败。两者可同时为真。
   - R1 在关系位置允许时，独立条件可先淘汰行，省去该行上的错误、非确定调用、警告或校验。被校验值不能决定是否执行自身的校验。
   - R2 只有确定项可提前。留在原处的项保持相对顺序和出现次数。
   - R3 普通过滤不能让原先无需计算的行新增错误。可错项可与完整前置条件按序移动。若前项留下，可错后项不能独自提前。不得跨越匹配或分区 TopN 扩大求值范围，也不从可错项推导新谓词或 RF。
   - R4 对实际需要的值保留 [ADR-0281](ADR-0281-argument-demand-preserves-sql-errors.md) 的实参需求和错误作用域，包括 NULL 检查与 IN。
   - R5 未使用的普通投影可剪除。内部断言及其计数依赖必须保留。相关标量子查询的校验投影只允许已证明的外层透传列穿过。结果、别名、派生表达式及 Join 或 RF 的间接引用均受校验约束。
4. **按关系位置应用。** INNER 的 ON 与 WHERE 逐项检查。可分享的单侧项可下移，无法移动的条件保留在各自的位置。唯一的可错提键例外是原连接条件中可独立定向的普通 `Equal`。原比较与两个操作数都须确定、无内部校验，选定的重载、物理类型与键语义都须合格。这样会让输入中未匹配行的 CAST 在配对前报错。`Identical`、`SubqueryFloatEqual` 仍需安全资格。NAA 的作用域和比较、LeftMark 按原三值逻辑处理，保留 UNKNOWN、空输入与值需求。OR 提取、等值推导和 RF 不继承例外。
   - 混合键在输入端投影表达式，分区按原键序匹配两侧。私有列不能成为外部可见分布。RF 按预投影前的真实来源和序号判断。
   - HAVING 与聚合 MV 补偿只能使用同组不变的键。浮点正负零等代表值可能影响后续计算，须检查嵌套类型与实际依赖。替换为已存列也要核对原引用。用完整合取证明包含，按原序补偿未覆盖项。全局聚合 MV 在空输入仍有一行，有源行补偿时不能使用。保留无补偿命中和分组 MV 到全局的汇总。
5. **按真实生效点放置 runtime filter。** 所有 Hash key 来源复用共同放置作者。Join 能排除一个键时，仍须核对消费者所在关系及生效点。取前 N 行及 LIMIT 保有原输入选择，合法的 Join 探测输入可以执行过滤。

## 读取和变更

FE 在每个原始扫描谓词内递归计算 TRUE 行的必要域。AND 求交，OR 对各分支共有的列求并，NOT 沿三值逻辑传递到叶子。不得对已经丢失列相关性的域直接取补。局部绑定沿原作用域解析，执行表达式保留原求值次数。无法表达或超过已有容量时，整项留给执行器，继续处理后项，不截断集合。类型、控制或资源错误继续上报。

普通读取只允许可精确表示的原子在 Provider 完整保证后省略，复合项和近似项保留原根。系统表只取声明键的可枚举值，保留过滤。DELETE 在每个原位置都得到精确覆盖后，才能依据空交集判空或请求 [ADR-0260](ADR-0260-iceberg-metadata-delete-proves-original-fields-on-each-round.md) 的吸收证明。行级变更沿用原冲突验证。EXPLAIN 在 FE 分开展示原始处置和最终保证。协议、物理包、执行器求值顺序和函数 ABI 不变。

## 代价与重新评估

过滤后的错误可见性会随计划改变。用户需要容错时应明确使用 TRY 或 TRY_CAST。若新增可观察动作、键比较方式、校验来源或类型表示，重新核对确定性、原需求与物理保证，再放宽适用范围。
