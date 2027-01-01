---
id: ADR-0461
title: "Preserve Iceberg logical types and retained field identity"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
partially-supersedes:
  - id: ADR-0178
    scope: "Allow UUID and unshredded V3 VARIANT data writes with type-aware Parquet output."
    link: "ADR-0178-iceberg-write-type-boundary-and-variant-layering.md"
  - id: ADR-0246
    scope: "Reject unallocated user field IDs during complete-ID Parquet registration."
    link: "ADR-0246-iceberg-add-files-uses-read-binding-and-atomic-registration.md"
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 Trino 484 Iceberg type writes and schema evolution"
code-anchors:
  - "novarocks/connector/iceberg/src/commit/data_writer/parquet.rs (DataParquetBuilder)"
  - "novarocks/connector/iceberg/src/schema_mapping/promotion.rs"
  - "novarocks/connector/iceberg/src/catalog_control/catalog_mutation/mapping.rs (stage)"
  - "novarocks/connector/iceberg/src/schema_mapping.rs (check_registration_ids)"
---

## 问题

同样宽的二进制列可能是 UUID 或 FIXED。普通结构也能有 metadata 和 value 两个字段。怎样在改写数据和演进 Schema 时保留原值和字段归属？

## 背景与执行事实

Iceberg 用字段 ID 绑定物理列。旧文件没有这个字段时按 initial-default 补值，省略列的新写入使用 write-default。文件整棵用户字段树没有 ID 时，名称映射决定哪些路径参与读取。以前忽略的路径也可能有数据。

当前 SDK 的通用 Parquet 写者会从 Schema 重建 Arrow 声明，不能完整传递 UUID 注解。Variant 的编码叶子没有用户字段 ID，不能按普通子字段汇总清单统计。详见 [Iceberg 格式](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/format/spec.md)和 [Parquet Variant 编码](https://github.com/apache/parquet-format/blob/master/VariantEncoding.md)。

## 考虑过的选项

按宽度或成员名识别逻辑类型会误读用户数据，属于设计否决。仅更新名称映射而不检查历史文件会让以前忽略的值成为新增列的值，同样属于设计否决。维护全表物理字段索引需要外部写者共同维护，当前因成本放弃。

## 裁决

1. Connector 读取冻结的表声明。含 UUID 或 Variant 的数据文件复用滚动写者和原发布过程，单独构造物理写者。UUID 使用带逻辑注解的 16 字节大端表示。V3 Variant 用带组注解的未拆列编码，保留外层 ID、内部字典、类型、父级有效位和空值。只按用户字段生成指标。读取根据 Parquet 组注解识别 Variant，编码子列不参与用户 ID 覆盖判定。等值删除键沿用独立准入。
2. 拓宽类型时按原字段 ID 分别转换两个默认值。物理 NULL 仍为 NULL。普通数据改写沿用已读的列值。
3. 登记完整 ID 文件前检查每个用户字段。高于表已分配范围的可分配 ID 可能在未来被分给新列，拒绝整批。保留已删除编号和格式保留编号的原处理方式。
4. 在一次变更中提交新 Schema、已有名称映射的必要别名和类型属性。改名保护 main，包括没有快照的状态。已有映射需要改变时，检查保留快照的清单与文件，比较实际路径按分段、点号连接及小写查找的结果。旧路径的未命中也要保留。提交约束包括已知引用、表身份、当前 Schema 和字段分配进度。

## 接受的妥协（诚实记录）

没有映射的普通改名无需读数据文件。首次通过 [ADD FILES](ADR-0246-iceberg-add-files-uses-read-binding-and-atomic-registration.md) 安装映射时，由迁移方核查存量无 ID 文件和历史引用，登记依据当轮 Schema 生成别名。Parquet 对路径每段和同级别名都按小写比较，历史路径检查使用相同规则。更新已有映射的代价与保留的清单和文件数相关，当前只检查 Parquet。先行注册的外来 ID 无法通过映射修复。只改属性、引用回到同一快照和新建引用超出 REST 快照条件的证明范围，部署时需要协调这些操作。已知冲突由调用方发新语句重新准备，结果未知时沿用原发布证据，不能重新提交。

## 何时重新评估

SDK 能输出相同注解、指标和空值语义时复核专用写者。若目录提供整版元数据条件提交，复核并发限制。大表演进的页脚读取成为瓶颈时，评估可跨写者校验的索引。
