---
id: ADR-0463
title: "Bind wildcard projections by source and ROW field ordinal"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
date: 2026-12-30
provenance:
  - "Discussion: 2026-12-30, BI-06 and the Trino 484 qualified wildcard migration decision"
code-anchors:
  - "novarocks/sql/planner/src/analyzer/row_projection.rs (expand_columns)"
  - "novarocks/sql/planner/src/planner/logical/build/window.rs (build_window_and_project)"
  - "novarocks/sql/planner/src/optimizer/rewrite/rules/subquery/scalar_apply_to_join.rs (scalar_result)"
---

## 问题

一个 SELECT 项可以产生多列，列名也可能重复或缺失。`p.t.*` 可能读取关系，也可能读取关系 p 上的 ROW 列 t。若忽略前缀，加入同名表会改变结果。若按名称重复求值，每个字段可能读到不同的易变值，或触发多次子查询。

## 决策

1. 沿用 [ADR-0261](ADR-0261-trino-sql-without-syntax-extensions.md) 的语法树。依据 [Trino 484 的作用域规则](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/sql/analyzer/Scope.java) 逐层查找分段关系名与限定 ROW 字段的来源。同层同时命中时报歧义。带点的引号标识符仍是一段。
2. [ADR-0420](ADR-0420-apply-row-filters-and-column-masks-at-relation-boundaries.md) 的访问身份决定关系列表。原列可见性由异步授权补全取得，在掩码投影后、关系列别名之前绑定到列身份。只有关系星号按有效会话筛列，显式读取仍检查原列。
3. 依照 [ADR-0218](ADR-0218-sql-output-declarations-and-stored-view-analysis.md) 保留可选 SQL 名称、完整类型与输出顺序。星号别名按位置赋给字段，普通投影标志保持 false。每次计算 ROW 展开有独立的值身份。分组检查原目标，聚合和窗口先在原语义位置完成，再投影一次计算结果并按序号读字段。直接 ROW 构造按参数分开，允许裁剪未使用字段。
4. 多列标量子查询沿用一次 Apply，先执行完整内层查询和单行约束，对空结果扩展 NULL 后才构造 ROW。单列结果保留原有父空值。全局断言在内部执行计划中保留标量用途，关联断言使用隐藏绑定，两者投影同一个类型化错误。普通断言保留原义。

## 接受的妥协

计算型 ROW 可能暂时保留未使用的字段。按值身份共享同一次展开，两个独立的调用各自求值。别名数量及后续序号随身份可见列变化，固定输出的查询应列出明确字段。

## 何时重新评估

增加嵌套字段下推或新的 Apply 改写时，重新验证空父值、易变调用、分组、跨批次行数、空输入 COUNT 与原列授权。若共享投影的中间宽度成为实测瓶颈，再评估按需物化。
