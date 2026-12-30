---
id: ADR-0469
title: "Bind historical reads and change windows before write analysis"
domain: [provider-spi, frontend-dml]
status: active
supersedes: []
superseded-by: null
related: [ADR-0225, ADR-0258, ADR-0369, ADR-0468]
date: 2026-12-30
provenance:
  - "discussion: 2026-12-29 Iceberg time travel and loading file changes with Trino 484 semantics"
code-anchors:
  - "novarocks/sql/planner/src/compiler/completion/period.rs (PeriodKey, timestamp_millis)"
  - "novarocks/connector/types/src/read_reference_facts.rs (snapshot_at_time)"
  - "novarocks/sql/planner/src/compiler/dml_catalog.rs (SqlDmlTableChangesAnalysis)"
  - "novarocks/query/table-write/src/planning.rs (bind_dml_source)"
---

## 问题

同一张表在一条语句里可能按两个时刻读取，也可能同时出现当前表和两个变更窗口。怎样让查询、建表和写入使用相同的来源语义，并保留各自的授权和发布边界？

## 背景与执行事实

[Trino 484 的时间指针检查](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/sql/analyzer/StatementAnalyzer.java#L6655-L6717)先按实际类型求值，再和语句开始时间比较。[连接器选择历史](https://github.com/trinodb/trino/blob/484/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/IcebergUtil.java#L1211-L1218)使用毫秒。主分支可再次指向旧快照，同一毫秒内也可能切换多次。事件函数只按父链定义窗口。

## 考虑过的选项

把参数先替换成毫秒整数会丢失本地时间的时区和截止点的小数部分。按物理表和所选快照合并两次时间引用，会丢失刷新时可能指向不同版本的请求。给写入单独实现事件读取，又要重复维护函数参数、视图身份和权限检查。

## 裁决

1. SQL 以原表达式和位置区分各处时间请求。原语句的规划 CPU 在目录查找前按会话和绑定参数求值。先按向上取到纳秒的时刻检查严格早于语句开始，再把 UTC 毫秒交给快照解析。恢复分析按原请求使用返回的事实，扫描可以共享同一已选版本。
2. 连接器保留历史的原顺序和重复切换。选择不晚于目标的最大时间，同值取第一项。普通查询、连接器重选和物化视图策略检查遵循同一规则。显式选择读取所选版本的列定义。
3. 写入沿原目录补全每次调用的描述，再绑定普通关系参数和写入赋值。MERGE 在来源绑定和访问检查完成后、逻辑规划前封闭目录观察。直接调用先检查函数执行权限，终点的所有业务列和事件列都受检查。视图沿 [ADR-0369](ADR-0369-authorize-view-bodies-in-their-execution-context.md) 的身份检查。原始事件写入其他表还需要目标权限。
4. 事件语义沿 [ADR-0225](ADR-0225-iceberg-manifest-source-binding-and-incremental-commits.md)。只建定义不读清单来证明数据可读。实际装载沿 [ADR-0468](ADR-0468-publish-iceberg-replacements-against-the-original-table.md) 的创建和发布路径，跨替换根的窗口不满足祖先关系。

## 接受的妥协

同毫秒稍后的切换只能按版本或引用精确定位。合法的空窗口和未开始的装载都可能留下空表。调用方需要结合来源身份、窗口、目标发布及行数决定是否推进位点。

## 何时重新评估

如果连接器引入行级变更流或按提交事务保存下游位点，需要另行定义事件身份、重放顺序和提交语义。
