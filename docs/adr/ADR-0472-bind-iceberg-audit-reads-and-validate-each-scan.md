---
id: ADR-0472
title: "Bind Iceberg audit reads and validate each scan"
domain: [provider-spi, sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes: [ADR-0192]
date: 2026-12-31
provenance:
  - "discussion: 2026-12-31 Trino 484 Iceberg metadata and scan policy"
related: [ADR-0260, ADR-0292, ADR-0351]
code-anchors:
  - "novarocks/connector/iceberg/src/typed_read/system_page_source.rs (read_snapshot_manifests)"
  - "novarocks/connector/iceberg/src/metadata_partitions_view.rs"
  - "novarocks/connector/iceberg/src/read_snapshot.rs (PreparedReadManifestList)"
  - "novarocks/query/statements/src/connector_read_facts/negotiation.rs (partition_filter_required)"
  - "novarocks/connector/iceberg/src/typed_read/table_handle.rs (validate_partition_filter)"
---

## 问题

从两次追加追溯订单 7 时，如何解释清单引用数与条目数不同？同一张表在连接两边读取时，哪一边需要补分区条件？

## 裁决

1. 按原语句绑定目录和元数据。目录发现先做可见性过滤，表、隐藏列和目录函数按各自身份检查权限。Worker 只解释原绑定给出的文件和版本。文件移除时沿原读取路径报错。
2. 一次引用在 `$all_manifests` 占一行，`reference_snapshot_id` 指出引用者。`$all_entries` 遍历同一批保留快照，按清单路径去重。若按数据路径去重，同一个文件的新增和删除会丢失一条。元数据日志另按成为当前版本的时间关联，不能从创建时间推断回滚后的状态。
3. `$partitions` 直接聚合 `$files` 的所有有效文件。没有统一分区字段时做全局聚合。公开文件列取实际文件事实。V3 行号和更新序列号按各自的继承规则读取，两者可以分别为空。
4. FE 从同一目录代取得配置和会话覆盖。在优化后保留每个扫描自己的静态谓词来源，协商后、冻结前由 Connector 检查。连接两边分区键相等时，优化器可以传递常量约束。仅按订单号相等不能把左侧日期约束交给右侧。动态过滤不参与判断。覆盖整表的修改和整理在原目标上检查。
5. 判断普通条件能否完整执行时，按所选快照引用的 DATA 清单取分区定义。只含删除条目的 DATA 清单仍然贡献定义。没有 DATA 清单时采用默认定义。元数据 DELETE 只对可能存活的文件证明可删除性，沿用 ADR-0260。两种判断共用一次清单列表读取。

## 影响

跨历史的成本随保留快照和清单数量增长。查询全部文件修改时刻需要额外读取对象属性。分区过滤要求默认关闭，开启时只校验条件来源，实际读取量仍由数据分布和裁剪能力决定。

## 依据

Trino 484 的 [扫描检查](https://github.com/trinodb/trino/blob/484/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/IcebergMetadata.java#L1212-L1253)、[数据清单选择](https://github.com/trinodb/trino/blob/484/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/IcebergMetadata.java#L3895-L3913)和[分区视图](https://github.com/trinodb/trino/blob/484/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/system/PartitionsView.java#L53-L103)。
