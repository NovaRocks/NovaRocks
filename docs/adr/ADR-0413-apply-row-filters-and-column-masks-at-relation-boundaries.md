---
id: ADR-0413
title: "Apply row filters and column masks at relation boundaries"
domain: [frontend-mv, runtime-role, sql-compiler]
status: active
supersedes: []
superseded-by: null
related: [ADR-0362, ADR-0369, ADR-0398, ADR-0407]
partially-supersedes:
  - id: ADR-0398
    scope: "Replace the unrestricted candidate eligibility in ruling 6. Preserve authorization of the original query before rewrite discovery."
    link: "ADR-0398-compute-materialized-views-as-their-owners.md"
date: 2026-12-26
provenance:
  - "discussion: 2026-12-26, Trino 484 policy evaluation, hidden INSERT inputs and materialized result reuse"
code-anchors:
  - "novarocks/server/coordinator/src/query_execution/completion_facts/policies.rs (PolicyReader)"
  - "novarocks/sql/planner/src/compiler/completion_catalog/policies.rs (PolicyBindings, request_policies)"
  - "novarocks/sql/planner/src/analyzer/policy.rs (protect_input, assert_insert_rows)"
  - "novarocks/server/coordinator/src/query_execution/dml/delete/absorption.rs (prove_delete_path)"
  - "novarocks/server/coordinator/src/mv/domain/refresh/strategy.rs (decide_for_policy)"
  - "novarocks/maintenance/mv/src/aggregate_refresh.rs (observe)"
---

## 问题

同一个表经不同视图和用户读取时，过滤和掩码在哪里生效？什么情况下可以复用先前计算的物化结果？

## 背景与执行事实

权限检查决定谁可以访问哪些列。行过滤决定哪些行能进入查询，列掩码决定这些行呈现的值。例如只保留东区订单并遮盖电话时，按原电话号码查询也找不到该订单。即使用户不输出地区，过滤仍要读取原地区并核权。

| 事实 | 谁提供，谁使用 |
|---|---|
| 进入某次表或视图引用的身份及受托要求 | 按 ADR-0369 切换检查上下文。策略指定用户只改变表达式的检查身份，语句的 `current_user` 保持原值 |
| 策略文本与依赖 | `PolicyReader` 异步获取规则和组。目录补全按引用、父表达式及身份收集子查询依赖。分析器使用本次绑定的输入 |
| 原始列和可见列 | `protect_input` 先过滤再同时投影所有掩码。每个掩码引用原始列，输出保留目标类型并从表达式取得可空性 |
| 已计算内容 | 存储表 S 和聚合状态表 T 各自引用绑定 B。B 的策略标记说明该次内容可能不完整。发布记录 P 单列策略读取的来源版本 |

## 考虑过的选项

- **只在返回数据页时遮盖，设计否决。** 这能简化规划，但原值已参与连接和聚合。写入、视图与子查询也没有统一的数据页出口。
- **用查询用户或策略文本摘要判定两次结果等价，设计否决。** 用户相同也可能使用不同的组和外部数据。Trino 484 允许换用户或换规则而保留新鲜的发布，强制重刷会改变这一行为。
- **所有命中策略的查询都禁用改写，成本否决。** 完整的候选可以在其输出上补做原查询的地区过滤。全部禁用会舍弃这类合法优化。反过来，受限发布丢掉的订单无法通过追加谓词恢复。
- **拟写行照读路径取文件列，设计否决。** 例如新行还没有文件路径。484 的已知越界行为无法表达有效的列值，提前返回 `NOT_SUPPORTED` 能给出明确诊断，且不限制读取已有文件。

## 裁决

1. **按引用检查。** 沿 ADR-0362 的每次调用选择规则。catalog 的过滤在前，系统过滤在后，所有过滤都必须为真。同一列多份掩码报错。先收集冲突，再分析可读列上的掩码，包括未投影列。只对当前展开链上的同身份同对象过滤或同列掩码判递归。
2. **按关系应用。** 基表、视图输出、系统表与元数据关系各自匹配。`information_schema` 沿用对象可见性过滤。变更函数按终点列及事件列独立授权，交付原值。统计采集使用原表，受限的统计展示使用规划估计。
3. **写入检查完整目标。** INSERT 在默认值和赋值转换后通过内部断言逐行校验。FALSE 和 NULL 都使整句失败。DELETE 命中过滤就走行级路径，包括无谓词及分支删除。两种操作均拒绝目标掩码。UPDATE、MERGE 和表过程拒绝目标过滤或掩码。物化视图维护按公开视图的列检查，复用同一次视图观察来定位私有存储，见 [ADR-0411](ADR-0411-maintain-owned-iceberg-storage-through-the-public-materialized-view.md)。显式 TRUNCATE 用 DELETE 权清空全表。
4. **先分析刷新，再判断新鲜。** 按 ADR-0407 从刷新者开始检查。新鲜时保留原发布和标记。按历史发布检查策略依赖，非确定表达式或缺少版本证明的来源不得判为新鲜。策略标记不进入定义摘要。
5. **按实际发布决定复用。** 受影响的内容仅在确定性单表扫描、过滤和投影且输入仅追加时允许增量追加，标记随旧结果保留。其他情况全量重算。聚合要分别查看 S 和 T 实际引用的 B，即使 T 领先或两次均命中策略也不能续用受影响的状态。直接消费受影响的上游发布会把标记传给下游。
6. **先授权原查询，再筛选候选。** 部分替代 ADR-0398 裁决 6。跳过带标记的发布。未受影响的候选按原定义匹配，原查询中的过滤和掩码参与正常改写。点名查询可用的物化结果时按公开对象应用读者策略。直接点名私有表时按该表独立授权。

## 接受的妥协（诚实记录）

换规则不会追溯修改已经发布的行。简单追加可能混合多批刷新者能看见的内容。修改规则后即使要求全量刷新，输入仍新鲜时也可能返回零行。部署者须控制刷新权限、读者和私有表的直接访问。一个布尔标记无法证明两次聚合输入相同，受影响的聚合会多做全量计算。

## 何时重新评估

- 若改写器无法表达新的受保护投影或补偿谓词，重新评估这类查询禁用改写的范围。
- 若连接器提供了拟写行的真实隐藏值，按列重新评估提前拒绝的范围。
- 若上游物化视图改为先展开再选择存储替代，替代判断需要同时考虑历史发布标记和本次展开路径命中的策略。
