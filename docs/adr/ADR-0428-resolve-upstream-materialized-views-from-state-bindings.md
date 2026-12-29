---
id: ADR-0428
title: "Resolve upstream materialized view names from the requested state binding"
domain: [frontend-mv, sql-language]
status: active
supersedes: []
superseded-by: null
partially-superseded-by:
  - id: ADR-0438
    scope: "Resolve upstream names from public view versions. Keep visibility, NULL and empty sets."
    link: "ADR-0438-publish-materialized-view-inputs-by-occurrence.md"
partially-supersedes:
  - id: ADR-0232
    scope: "Decision 7 only for reading upstream_materialized_views and returning NULL. Preserve row visibility, other columns and management authority."
    link: "ADR-0232-statement-owned-maintenance-statistics-and-state-surfaces.md"
related:
  - "ADR-0312-observe-query-details-from-the-original-statement.md"
date: 2026-12-27
provenance:
  - "discussion: 2026-12-27 upstream identity projection on the original statement"
  - "commit: c7ae8517f8"
code-anchors:
  - "novarocks/maintenance/mv/src/system_tables.rs (project_rows)"
  - "novarocks/maintenance/mv/src/inventory_dependencies.rs (InventoryDependencies)"
  - "novarocks/query/statements/src/system_tables/coordinator.rs (materialized_view_states_registration)"
---

## 问题

查询 `system.runtime.materialized_view_states` 时，一张仍可解释定义和来源的只读物化视图，能否列出上游公开名？空数组和 SQL NULL 各表示什么？

## 背景与执行事实

ADR-0232 第 7 条把上游读取限制在可管理对象。仓库在 `c7ae8517f8` 已经移除这一条件。存储属性、维护权限与来源绑定分别变化。尚未发布结果的视图也可以有可解释的来源。仅按可管理性决定该列会丢失排查依赖所需的事实。

## 考虑过的选项

- 依管理状态过滤。设计否决。相同的来源绑定仅因写入资格变化就失去依赖信息。
- 无条件枚举上游。设计否决。未选列时仍会引入目录访问及额外失败。
- 按请求投影，并在原目录观察中核实身份。采用。

## 裁决

1. 沿用原语句的行可见性和授权。未请求该列时不为它读取上游。缺少可解释的状态绑定时保留可见行，该列为 SQL NULL。
2. 有绑定且选中该列时，`MANAGEABLE`、`READ_ONLY` 和 `UNAVAILABLE` 使用相同规则。按绑定中的来源出现记录定位命名空间，在原目录代次逐页读公开名，同时核对公开视图 UUID、存储表名和存储对象身份。
3. 返回核验成功的完整公开名，去重并排序。没有匹配时返回 `[]`。逐项不可用和应传播的读取错误沿原分类处理。列出名字不授予读取、刷新或管理上游的权限。
4. 仅替代 ADR-0232 第 7 条中这列的读取条件和 NULL 规则。其他列、原语句清理责任与管理入口保持原约定。

## 接受的妥协（诚实记录）

选中依赖列可能需要读取多页目录，也可能因原目录读取失败而失败。同名对象换代、旧存储被替换或逐项略过会让结果少于绑定中记载的依赖数。该列不能用作完整依赖图或刷新授权。

## 何时重新评估

公开身份格式、目录清单能力或依赖列的可见性要求变化时，重新评估查询条件与匹配依据。
