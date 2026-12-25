---
id: ADR-0396
title: "Report planner estimates and rule costs in Trino's form"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
date: 2026-12-25
provenance:
  - "discussion: 2026-12-24 Align planning diagnostics with Trino 484"
code-anchors:
  - "novarocks/sql/planner/src/explain/estimates.rs (node_estimates, render_estimates)"
  - "novarocks/sql/planner/src/optimizer/statistics.rs (KnownCosts)"
  - "novarocks/sql/planner/src/optimizer/memo.rs (Memo::reordered_joins)"
  - "novarocks/sql/planner/src/compiler/rule_statistics.rs (RuleRecorder, SqlRuleStatisticsObserver)"
  - "novarocks/query/statements/src/optimizer_rules.rs"
---

## 问题

用户想知道优化器怎样估算、为什么选中这个连接顺序、规划时间花在哪里，EXPLAIN、查询详情和系统表各自给出什么？新增一项优化或一个物理算子时，要为诊断补上什么？

## 背景与执行事实

| 位置 | 内容 | 范围 |
|---|---|---|
| 物理计划的 `Estimates` | 行数、输出字节数和节点自身的 CPU、内存、网络成本 | 每个优化器估过的节点一行 |
| `EXPLAIN ANALYZE VERBOSE` 的 `Reorder joins cost` | 同一个连接的行数与累计成本 | 按成本选出的内连接 |
| 查询详情的 `optimizerRulesSummaries` | 这条查询最耗时的规则和整体步骤 | 单条查询，按耗时取前几条 |
| `system.runtime.optimizer_rule_stats` | 每条规则的执行次数和耗时分布 | 本 FE 启动以来的全部查询 |

缺少基表行数时，优化器用占位值继续选计划。占位值参与计算，却没有统计依据。文字在计划冻结时写成注解，之后的显示只搬运文字，不再解释数字。

同名字段在两个统计位置的含义不同，这是 Trino 484 的现状。查询详情的 `invocations` 数检查过的节点，系统表的 `invocations` 数真正执行的次数。系统表的 `average_time` 是微秒，分位数是纳秒。

## 考虑过的选项

- **自有的诊断内容，成本否决。** 广播判断的依据、统计来源、落选候选能更直接地解释选择。它们要在搜索里多处留证，每次改搜索都要维护，读者主要是少数开发者。Trino 靠累计成本、规则耗时和 `SHOW STATS FOR` 支持排查。
- **显示占位数字并加标记，设计否决。** 默认的 100000 行很容易被当成真实估算。
- **统一系统表的时间单位，设计否决。** 同名同类型的列给出不同数量级，会让从 Trino 迁来的脚本算错。
- **规则改用 Trino 的名字，设计否决。** 两边的规则拆分不同。规则名同时是 `novarocks_disable_optimizer_rules` 的取值，用户看到耗时后要能关掉同一条规则。
- **计划基准保存成本数字，成本否决。** 变长列宽取自数据文件，广播成本取决于计价节点数，与优化器无关的改动也要重录。Trino 的计划基准只存形状。

## 裁决

1. **名称、位置、格式和含义照 Trino 484，名字是 NovaRocks 自己的规则名。** Trino 没有的展示不另外设计。成本公式不同，数值不承诺与 Trino 相等。
2. **每一项各自判断依据，没有依据就写 `?`。** 公式读了哪个输入的行数，这一项就依赖哪个输入。修改 `compute_cost_estimate` 时同时修改依据，单测逐个改变输入行数来核对。
3. **成本写在真正做这份工作的节点上。** 接收节点写交换的成本。公共子表达式提取改写节点后，重算自身成本，累计成本保留选优时的数字。
4. **累计成本只在每一项都有依据时显示。** 算进一个占位值，这个数就不能说明什么。它只影响显示，不改变重排。
5. **新增的优化工作必须进入规则统计。** 逐节点的规则走公共的规则执行路径，对整份计划做一次的步骤登记为整体步骤，只进查询详情。漏掉一个步骤，用户看到的耗时就对不上规划时间。
6. **统计不能影响语句。** 观察者没有返回值。规则报错、取消或超时后，已有记录仍然交出，原错误不变。取消和超时不计入 `failures`。
7. **计划基准只比较行数和 `?`。** SQL 测试工具把字节数和成本换成 `<SIZE>`、`<COST>`。需要准确数字时，用只有定长列、固定计价节点数的用例关闭替换。

## 接受的妥协（诚实记录）

用户不能直接看到某个候选为什么落选，也看不到广播判断所用的有据大小和统计来源。开发者用优化器单测和调试定位。

默认的计划文本变长，每个节点多一行。

内存的累计成本是各节点相加，Trino 取执行过程中的峰值。显示的是优化器实际比较的数字。

占位符会掩盖端到端计划里算错的成本。公式由单测保护，端到端数字只有一个用例核对。

累计统计只在内存里，FE 重启后清零。

## 何时重新评估

- 用户反复需要知道落选原因，而累计成本和关闭规则的对照都不能回答时，评估候选级诊断。
- Trino 改变这些字段的含义或单位时，重新核对。
- 出现需要跨重启比较规则耗时的真实场景时，评估把累计统计接入指标系统。
