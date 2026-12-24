---
id: ADR-0387
title: "Project Iceberg partitions once per spec from writer semantics"
domain: [provider-spi, table-maintenance]
status: active
supersedes: []
superseded-by: null
date: 2026-12-24
provenance:
  - "discussion: 2026-12-23 one partition projection for manifests, files and metadata DELETE"
  - "reference: Trino 484, Iceberg Java 0.10.0 and 1.12.0"
code-anchors:
  - "novarocks/connector/iceberg/src/manifest/scan_pruning/projection.rs (project_partition)"
  - "novarocks/connector/iceberg/src/manifest/scan_pruning.rs (PartitionProjections, SpecProjection)"
  - "novarocks/connector/iceberg/src/typed_boundary.rs (select_planned_files)"
  - "novarocks/connector/iceberg/src/commit/filter_delete/condition.rs (ConditionJudge)"
---

## 问题

怎样由源列条件推出文件可能的分区值，使清单裁剪、文件裁剪和元数据 DELETE 对同一个值得出一致的结论？

## 背景与执行事实

文件里存的分区值由写入器在写入时算出。它与“按当前列类型精确计算的变换”在下列情形不同：

| 情形 | 写入器存下的值 |
|---|---|
| 微秒时间戳的 `hour`，小时数超出 INT | 按 32 位折回，极晚的时间落到负的小时 |
| 整数 `truncate`，最小值附近 | 越过类型下限的那一个倍数按写入类型折回成一个很大的值 |
| 整数 `truncate`，INT 写入且宽度大于 2³⁰ | 中间加法也可能溢出，结果不随源值单调变化 |
| 列类型提升前写入的文件 | 按旧类型计算。桶号和折回位宽都可能不同，旧 schema 还可能已从元数据中清除 |
| Iceberg Java 0.10.0 及更早的负时间分区 | 比正确值大 1，DATE 上的 `day` 除外 |
| Iceberg Java 1.12.0 的部分负时间戳 | 比正确值小 1 |

`Domain` 保存一列的多段区间和 NULL 许可，`Domain::overlaps_bounds` 判断它与一组上下界是否相交。清单摘要是一组上下界，文件的分区值是上下界相等的摘要。

## 考虑过的选项

- **只换算条件里写出的端点。设计否决。** Iceberg Java 的 `Projections` 采用这种做法。它实现简单、单边条件天然有选择性，但会漏掉折回的行和类型提升前写入的行。
- **清单、文件和 DELETE 各自换算。设计否决。** 每处可以只覆盖自己需要的条件，但上表的每一种情形都要重复实现，任何一处遗漏都会漏读或误删。
- **为“整文件命中”另写一套严格投影。设计否决。** Iceberg Java 采用这种做法。同一个折回缺陷要在宽松和严格两套规则里各修一次。
- **DELETE 按整列条件和它的补集各投影一次。设计否决。** 投影数更少，但区间两端分别由分区和列统计证明时无法合并证据，多区间条件的补集还可能超过段数上限。
- **每个规范投影一次，所有使用者共用。** 采用此方案。

## 裁决

1. **一份投影。** `project_partition` 把源列 `Domain` 换算成分区值 `Domain`，承诺满足条件的行的分区值一定在其中。它不知道结果由谁使用。读取时每个规范遇到时建立一次，清单摘要与文件分区值共用。DELETE 在每轮提交按当轮元数据建立。
2. **按写入类型取并集。** 由当前类型和表格式版本推出合法的写入类型。BIGINT 含 INT，V3 的 TIMESTAMP 与 TIMESTAMP_NS 含 DATE。每种类型各自换算后合并。
3. **先在更宽的整数里算，再按写入位宽折回。** 小时折回成一段区间，整数截断折回成单独一个点。普通数据仍保有选择性。中间加法可能溢出时，只放开到该写入类型的整数范围。
4. **两种时间偏差分开放宽。** 负的上端加 1 容纳旧写入器，DATE 上的 `day` 除外。负的下端减 1 只用于时间戳写入。
5. **NULL 独立判断。** 支持的变换把 NULL 变为 NULL、非空变为非空。非空部分算不出时仍沿用源列的 NULL 许可。变换为 void 或未知时不作任何推断。
6. **各分区字段独立判断。** 任一字段不相交即可排除。不追踪同一个源值在多个变换下是否同时命中。
7. **整文件命中由反面证明。** DELETE 逐个比较式判断。分区值不在比较式的投影内，则没有行命中。在其中而不在反面的投影内，则全部命中。两边都在时用列统计判断同一个比较式，仍分不清就沿 [ADR-0260](ADR-0260-iceberg-metadata-delete-proves-original-fields-on-each-round.md) 报错。identity、DATE 上的 `day` 和宽度 1 的截断保留原值，直接比较。

[ADR-0298](ADR-0298-iceberg-scans-prune-manifests-from-pinned-summaries.md) 的清单选择资格、[ADR-0348](ADR-0348-prune-iceberg-files-with-typed-domains.md) 的文件统计规则和 ADR-0260 的提交语义继续有效。本条规定三者共用的分区证据。当前实现在列统计之后判断文件的分区值，两者独立取交，次序不属于长期契约。

## 接受的妥协（诚实记录）

| 对照 Iceberg Java 1.12.0 | NovaRocks 的差异与代价 |
|---|---|
| 折回的行会漏读 | 保留这些行。投影多出一段区间或一个点 |
| 提升前写入的行会漏读 | 保留这些行。每个写入类型多一次换算，偶尔多读一个分区 |
| 不放宽时间戳写入的下端 | 边界在 1970 年以前时可能多读一个相邻分区 |
| 严格投影在 1970 年以前的边界上能给出结论 | 缺少列统计的文件可能分不清，元数据 DELETE 会报错 |

一个字段的换算内部不检查取消。换算量受现有段数上限约束，取消最多再等一个字段。

## 何时重新评估

- 同列多个变换的表出现明显多读时，评估按源值保留各变换之间的关联。
- Iceberg 规范新增变换或类型提升时，先补写入类型和折回规则，再允许投影。
- 有工作负载因 1970 年以前的边界和缺失统计而频繁报错时，重新评估元数据 DELETE 的准入。
