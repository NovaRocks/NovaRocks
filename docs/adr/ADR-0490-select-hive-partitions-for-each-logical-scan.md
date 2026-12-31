---
id: ADR-0490
title: "Select Hive partitions for each logical scan"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: 2026-12-31 Hive partition selection and scan limits"
  - "reference: Trino 484 HivePartitionManager, HiveMetadata, InternalConnectorExpressionEvaluator and BackgroundHiveSplitLoader"
related: [ADR-0382, ADR-0460, ADR-0472, ADR-0486]
code-anchors:
  - "novarocks/sql/planner/src/compiler/completion_driver/relations/partitions.rs (Batch, evaluator)"
  - "novarocks/query/statements/src/connector_read_facts/negotiation/relations.rs (Planned)"
  - "novarocks/connector/hive/src/read/partition/selection.rs (Prepared)"
  - "novarocks/connector/hive/src/read/partition.rs (load)"
---

## 问题

同一张表做自连接，两边分别只读一天。两个扫描能共用什么？当查询要求的键为 1 和 3，HMS 却返回 1、2、3 时，哪些分区占用扫描额度？

## 背景与执行事实

同一语句按绑定共享表观察。授权及策略进入改写后，每个扫描拥有自己的列和谓词。FE 可以在逻辑改写和成本搜索之间暂停编译并取得连接器事实。选优之后的读取协商仍负责投影、最终校验及冻结。

## 考虑过的选项

- 按表绑定保存选中的分区会把一个别名的限制带到另一个别名。
- 直到枚举文件才申请候选名，规划期就无法使用完整分区集合。
- 按返回名字数或详情批长计数，会把尚未取出的分区计入限额。

## 裁决

1. 分区表在每个逻辑扫描单独申请选择。FE 以当前申请的控制上下文向 HMS 取名，选优期间仅引用返回的句柄。引擎保留原列、表达式和统计身份，关闭下推时不交付谓词。扫描引用在最终读取仍须与表绑定、目录和会话匹配。
2. 对分区列分别简化域。范围过多时取首尾边界并保留 NULL 许可。只将可表示为规范单值的键发给 HMS，默认数值键走通配。依次解码原名，按未简化的域预筛。引擎仅对确定性、已绑定的剩余条件尝试纯求值，求值无法判定时保留候选。
3. 完整装入时保留原名和类型值。最终下推只可确认已完整执行的分区域。超过预加载阈值时丢弃已筛前缀，从第一个原名按压缩域重放。SQL 仍计算剩余表达式。后续统计和元数据优化须区分两种来源。
4. 选优后按目标目录、库和每个保留扫描检查强制过滤，缺少合格条件返回 `QUERY_REJECTED`。执行期从详情迭代器取出分区时才递增本次扫描的计数。超过目录上限返回 `HIVE_EXCEEDED_PARTITION_LIMIT`，不再列该分区的文件。

## 接受的妥协（诚实记录）

延迟模式会重复解码候选。以域阈值 1、扫描上限 2 查询 1 和 3，预加载 2 时只取两份详情。预加载 1 时重放范围包含 2，取出第三个分区就触发上限，SQL 残余来不及排除 2。保留这个与 484 相同的失败边界。

## 何时重新评估

引入分区投影、动态过滤、按批并行装载或分区统计时，复核选择身份、完整性、取出顺序和限额。
