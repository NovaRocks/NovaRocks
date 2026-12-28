---
id: ADR-0431
title: "Own ordinality in the expansion host"
domain: [sql-language]
status: active
supersedes: []
superseded-by: null
date: 2026-12-28
provenance:
  - "discussion: 2026-12-27 UNNEST output positions and bounded expansion"
  - "discussion: 2026-12-27 TRC-12-05 top-level row fields and saved views"
code-anchors:
  - "novarocks/scalar/collection-functions/src/table_unnest.rs (expand_columns)"
  - "novarocks/sql/planner/src/analyzer/resolve_from.rs (analyze_unnest)"
  - "novarocks/scalar/functions/src/authoring/table.rs (TableProjection)"
  - "novarocks/execution/physical-plan/src/plan.rs (TableFunctionOutput)"
  - "novarocks/execution/kernel/src/exec/operators/compiled_table_function.rs (ExpansionProgress)"
---

## 问题

一条父行可以跨多个输出页，多个数组又可能长短不同。谁负责生成每条展开记录的位置，并区分真实元素和左连接保留的空行？

## 背景与执行事实

`UNNEST` 将同一父行的多个数组按位置对齐。设一条父行的最长数组长度为 L，NULL 数组计零。即使所有数据列恰好都为 NULL，L 仍然可能大于零。对于 `ARRAY[NULL]`，第一个位置存在。对于空数组，只有 LEFT 会多保留一行。

| 承担者 | 持有的事实 |
| --- | --- |
| `TableProjection` | 每个实参按绑定顺序贡献连续的数据字段。所有输入共同决定展开长度 |
| `TableFunctionOutput` | 透传列、函数结果列和可选序号各有明确来源。序号有独立的列身份 |
| `ExpansionProgress` | 当前父行、实际长度、已消费偏移和本页选定的区间。宿主知道是否应用 LEFT |

## 考虑过的选项

- **展开后计算窗口序号，设计否决。** 可以复用窗口算子，但父键可能重复，交换也可能打乱输出。按业务键分区无法恢复原始位置。
- **额外构造整条序列，设计否决。** 便于利用已有的多数组对齐，但会随最长数组一次分配全部序号，破坏 ADR-0370 的按页交付约束。
- **宿主按已选区间生成，采用。** 同一份游标可以解释补行和跨页偏移。与 Trino 484 的展开列裁剪规则一致，上层裁剪仍保留全部实参的映射。
- **跳过未读取的数据字段，待评估。** 这能减少宽行复制，需要同时保留决定行数的输入和可重放的字段映射。

- **按别名数量在整行与字段之间切换，设计否决。** 单字段 ROW 两种读法的别名数量相同。星号和保存的视图也不能靠别名数量判别。

## 裁决

1. **先绑定数据列，再分配位置列。** 末列序号是独立的 BIGINT。别名按最终列数检查，函数返回值的下标只计数据字段。协议将序号编码为独立分支，缺失输出种类时拒绝解码。
2. **按父行计数。** L 大于零时，本页第 j 个元素的序号为区间起点加 j 加一，起点和 j 均从零开始。短数组的补空不打断编号。L 为零时，LEFT 只补一行，序号为 NULL。
3. **按页分配。** 选段时计入重复父列、所有数据字段及请求的序号。只为当前页构造序号，输出受阻时保留当前位置和待交付结果。上层只取序号或计数时仍按全部实参决定长度。

**行数组与位置。** 按 Trino 484 的规则，ARRAY(ROW) 每个元素贡献一个位置，按字段下标仅展开第一层，MAP 的复合键值保持完整。每个字段分配独立列身份。只有显式的关系别名可限定字段。当前作用域合并后按可见名称与限定名判断歧义。整行 NULL 在本页生成各字段共同的补空区间，覆盖子列的物理值，保留位置。页预算和复制使用同一行有效位。

## 接受的妥协（诚实记录）

单字段从整行切换到字段可能保留视图的公开类型却改变 `IS NULL` 的值。采用[显式包装与部署前核对](../guides/zh/user-guide/connectors/iceberg/row-unnest-upgrade.md)，不引入兼容选项或自动替换。包装可能增加一次数组构造。

输出投影发生在完整展开之后，只取序号时仍有数据列的复制和页内存成本。变长字段需要在复制前检查所选载荷。有效位按每个可空单元一字节保守估算，实际按位存储，部分页会提前交付。

## 何时重新评估

若只取序号或计数的宽行查询显示未选字段复制占主要开销，评估在保持全部长度来源、列身份和失败行为的前提下，向内核传递字段选择。若有效位估算明显降低每页行数，比较按位累计的开销与节省的页数。
