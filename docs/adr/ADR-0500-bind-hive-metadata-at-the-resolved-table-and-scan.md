---
id: ADR-0500
title: "Bind Hive metadata at the resolved table and scan"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: 2026-12-31 Hive hidden columns, partitions and properties"
  - "reference: Trino 484 HiveUtil, InternalHiveSplitFactory, PartitionsSystemTableProvider and PropertiesSystemTableProvider"
related: [ADR-0488, ADR-0489, ADR-0490, ADR-0492, ADR-0499]
code-anchors:
  - "novarocks/connector/hive/src/discovery.rs (Catalog::observe)"
  - "novarocks/connector/hive/src/read/metadata.rs (Batch)"
  - "novarocks/connector/hive/src/read/splits.rs (path_matcher)"
  - "novarocks/connector/hive/src/read/pages.rs (FileSplit::hidden)"
  - "novarocks/sql/planner/src/compiler/completion_driver/relations/partitions.rs (evaluators)"
  - "tests/system-test-runner/src/scenarios/hive_hidden_access.rs (HiddenAccess)"
---

## 问题

同一个 `"orders$partitions"` 经目录转发后可能表示 Hive 分区名或 Iceberg 快照内的文件聚合。Hive 分区没有文件时仍有分区名，分区键值相同的两个名字还可能指向不同目录。怎样在查询、列举和授权时使用同一份解释？

## 裁决

由路由终点解释完整名称。Hive 先读取基表定义。分区表提供 `$partitions`，表参数提供 `$properties`。若不提供分区关系，仍需区分普通查找中确实缺失和存在占用保留名称的物理表。前者按入口返回缺失或转发失败，后者报告 `HIVE_INVALID_METADATA`。Iceberg 继续用原快照和文件清单计算分区聚合。

只有成功绑定的元数据关系携带基表名。列举和读取用这次观察的身份执行 ADR-0489 的目录列权限检查。系统规则、行过滤与掩码保留实际对象。仅从名称可以决定是否需要先解析，不能据此授权。

Hive 两种关系通过普通的类型化读取接口提交。协调器用当前扫描的分区约束取得 HMS 或投影名称，不读取分区详情、数据文件或文件统计。每个名字贡献一行，保留 SQL 残余。属性名按原键的 UTF-16 顺序排列，和原始字符串配对后再转为小写列名。空属性仍有一行。Worker 只接收投影所需的值，计数只需行数。

## 文件读取

`$path`、`$file_size` 和 `$file_modified_time` 随实际目标文件冻结。仅分区表另有 `$partition`，保留原始名称。隐藏列可以显式引用，星号和普通列清单不展开。Worker 依据解码出的行数重复文件常量。切分范围不会改变文件长度，清单中的重复引用也各自贡献行。

协调器在目录缓存之后、拆分范围之前判定路径域和可独立求值的条件。缺少普通列等无法判定的条件保留给执行阶段。分区选择与文件列举共用不可变表达式，后者按当前请求的取消信号和截止时间求值。计划阶段的观察者不进入扫描，也不把表达式发送给 Worker。

## 验证

`connector/hive-hidden-access` 对照真实上传对象检查文件列和请求，分别验证列权限、保留名冲突、同值异名的分区和双向目录转发。元数据用例不提供分区详情，检查 Hive 没有存储请求。外部 Hive 套件中的 `hive_metadata_columns` 用同一份准备好的 HMS 和对象输入供两端显式比较。
