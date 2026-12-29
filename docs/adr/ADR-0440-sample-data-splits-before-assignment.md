---
id: ADR-0440
title: "Sample data splits before assignment"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes: []
date: 2026-12-28
provenance:
  - "discussion: 2026-12-28 TRC-12-17 TABLESAMPLE SYSTEM"
code-anchors:
  - "novarocks/sql/planner/src/analyzer/sampling.rs (sample_splits)"
  - "novarocks/sql/planner/src/planner/table.rs (SqlScanSource::add_system_sample)"
  - "novarocks/query/statements/src/preparation/split_sampling.rs (SplitSampling)"
---

## 问题

`t TABLESAMPLE SYSTEM (50)` 要让同一段数据一起留下或一起跳过。段由谁划分，在哪一步取舍？

## 背景与执行事实

Iceberg 读表时把数据文件切成 Split，每个 Split 带文件、起止位置和要应用的删除信息。FE 逐批取得 Split，量好长度后分给各个 Worker。一个大文件的几个 Split 可能去往不同的 Worker。

Trino 484 在 FE 上包住 Split 来源，每个 Split 抽一次随机数。它沿计划向下找来源，找到一个就抽样，找到零个或多个就不抽样，直接返回全部行。

## 考虑过的选项

- **按整个文件取舍，否决。** 大文件的几个 Split 会绑在一起，样本更粗。
- **在 Worker 上按页取舍，否决。** 被舍弃的段仍要打开文件，重发的 Split 还可能得到不同的决定。
- **在 FE 取得 Split 后、分配前取舍，采用。** 与 Trino 相同，Worker 看到的仍是普通 Split。

## 裁决

1. **一段就是连接器枚举出的一个数据 Split。** 引擎不再切分或合并它，删除信息随它保留。
2. **取舍发生在 FE 交给调度器之前。** 调度器只持有留下的 Split，换 Worker 或重发都不会重新抽取。一批全部舍弃不代表枚举结束。
3. **比例挂在它抽样的那次读取上。** `SqlScanSource` 从里到外保存每层的比例，读取请求和冻结的读取事实原样带给 Split 来源。内层舍弃的段不再参与外层的抽取。
4. **抽样只能落到一张基表上。** 分析时沿筛选、投影和其他抽样向下找，这些步骤逐行进行，不改变行来自哪一段。遇到 JOIN、聚合、DISTINCT、LIMIT、窗口、WITH 引用或元数据表就返回 `NOT_SUPPORTED`。
5. **端点不需要段。** 0 和 100 对任何关系都有确定的结果，与 [ADR-0439](ADR-0439-sample-rows-with-a-filter-at-the-relation.md) 走同一条路。
6. **抽样后的读取不再代表整张表。** 它不参加物化视图改写，不与同表的另一次读取视为相同，也不提供主键和外键事实。

## 接受的妥协（诚实记录）

- Trino 对没有段或有多个来源的关系返回全部行。这里返回错误，用户不会把全量结果当成样本。
- WITH 引用即使只出现一次，也不能在外面写 SYSTEM。是否支持不取决于优化器有没有内联定义，代价是用户要把抽样写进定义。
- 清单仍要读完，省下的是被舍弃段的数据读取。

## 何时重新评估

- 其他连接器恢复读取时，先确认它的 Split 是否适合作为一段。
