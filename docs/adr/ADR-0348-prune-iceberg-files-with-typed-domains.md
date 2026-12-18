---
id: ADR-0348
title: "Prune Iceberg files with typed domains and borrowed manifest bounds"
domain: [provider-spi]
status: active
supersedes: []
partially-supersedes: [ADR-0018]
superseded-by: null
date: 2026-12-18
provenance:
  - "discussion: 2026-12-18 Iceberg file metrics and shared domain overlap"
code-anchors:
  - "novarocks/connector/types/src/predicate.rs (Domain::overlaps_bounds)"
  - "novarocks/connector/iceberg/src/typed_boundary.rs (planned_files_from_observation)"
  - "novarocks/connector/iceberg/src/typed_boundary/file_metrics.rs (ColumnBinding)"
  - "novarocks/connector/iceberg/src/typed_read/split_source.rs (file_pruning_decision)"
---

## 问题

Iceberg 在分派分片前如何利用多段静态条件跳过文件，同时保留 SQL 复核、动态过滤和完整枚举各自的语义？

## 背景与执行事实

[ADR-0327](ADR-0327-separate-predicate-movement-from-scan-constraints.md) 区分行级原式和扫描必要条件。
一列的多个区间取并，列与列之间取交。各列分别存在候选时，仍可能找不到同时满足所有条件的行。
[ADR-0298](ADR-0298-iceberg-scans-prune-manifests-from-pinned-summaries.md) 规定何时能跳过整份清单。
只有打开数据清单后，FE 才能按路径给实际排除的文件记账。

| 事实 | 使用者和范围 |
|---|---|
| 表句柄有效域 | 已保证与未保证部分求交，贯穿预选和游标 |
| 最终提议 | 预选按冻结存储声明投影后与有效域求交。包括本轮未承接的必要条件，不再读取之前撤回的条件 |
| 文件统计 | 以顶层源字段 ID、原类型、文件规范和分区元组解释。清单界只约束普通值，缺 NULL 数时仍允许 NULL |
| 动态条件 | 游标打开新文件前使用本批快照。已签发范围保持原样 |

## 考虑过的选项

- **设计否决。** 将同列区间拆成必须同时成立的比较会漏行。只取最小连续覆盖段虽然保守，却会丢失本来可以排除的空隙。
- **成本否决。** 把所有静态列的统计写入每个分片可以共用动态路径，但会重复编码宽列并使本地比较受传输长度限制。
- **采用共享判交。** 沿用 Trino 的有序区间和逐列必要条件思路。Connector 负责值序和判交，各格式负责判断证据是否可信。

## 裁决

1. **按源字段绑定，按完整域判断。** 普通表和已准备表共享 FE 文件循环。保留指定集合及来源选择，完整枚举先看文件再逐一判断。只有允许静态筛选且域有约束时才按静态规则排除零行文件。
2. **分别验证 NULL 和普通值。** 可选统计缺失只放宽对应分支。已知计数冲突、倒置界及非空文件的 identity 矛盾仍报错。按值序二分定位首个候选段，保留开闭端点。比较借用清单值，无需构造交集。
3. **按真实用途传输。** 仅为动态过滤请求列生成文件统计域。过长的可选端点在投影前放宽，保留独立可编码事实。游标先判有效域与文件域，再判两者和动态域是否有共同候选。三者两两相交仍可能无共同值。
4. **精确保证单独协商。** 本条替代 ADR-0018 中 Iceberg 私有物理谓词传递及不声明 Exact 的描述。通用协商、开关与残式规则继续有效。旧扫描接口逐项返回 Unsupported。类型化读取仅在原字段绑定和全部适用分区规范的变换均证明吸收时授予对应保证。文件裁剪不能授权移除原式或元数据删除。BE 保持删除和行级语义，Parquet 行组与页的统计解释归文件读取层。

## 接受的妥协（诚实记录）

列域丢失跨列相关性，外扩统计、类型不相容或动态传输放宽都可能多读。共享判交只回答可能性，构造实际交集仍需满足现行表示限制。选择文件不省去原有删除观察和清单解码。

## 何时重新评估

- 若分片能跨范围共享统计且已有测量显示重复读取或计算成本显著，再比较扩大传输范围与保留本地判交的成本。
- 若引入新的统计类型或排序规则，先确认格式、SQL 与读取器值序一致，再扩大静态判交资格。
