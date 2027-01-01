---
id: ADR-0486
title: "Bind native historical selections with statement observations"
domain: [provider-spi, storage]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: approved PAI2-08 native read selectors"
code-anchors:
  - "novarocks/connector/api/src/connector/metadata.rs (ConnectorHistorySelector)"
  - "novarocks/catalog/service/src/query_catalog/relation.rs (StatementRelationObservations)"
  - "novarocks/connector/paimon/src/history.rs (select)"
  - "novarocks/connector/paimon/src/catalog/view.rs (FrozenReadView)"
  - "novarocks/connector/paimon/src/system_read.rs (suffix)"
---

# ADR-0486 在语句内按连接器原生语义固定历史读

## 问题

表改名或列改名后，当前定义和历史定义可能对应同一个数据快照号。直接复用编号会绑定错误的字段。已过期的快照也可能仍被标签引用。

## 背景与执行事实

SQL 层能计算版本或时间表达式。Paimon SDK 可以区分快照号、时刻与标签，返回历史定义和快照。SDK 系统表在一次读取中物化结果。生产入口目前缺少对元数据敏感列的独立授权和物化内存上界。

## 考虑过的选项

按编号复用现有快照会丢失请求类型。执行端重新解析标签会使重试读取不同内容。在 SQL 层解析 SDK 元数据会重复实现快照选择规则。

## 裁决

连接器显式选择原生历史接口，默认沿用既有解析。以语句、底表与完整选择器缓存观察结果，使用当前主体重新绑定。授权后从原表调用 SDK 严格选择一次，冻结所选字段与完整快照。当前位置、分支、定义、读取模式和实际快照共同参与版本比较。Worker 仅使用冻结配方。时刻按毫秒向下取整，数字字符串仍是名称。名称与分支冲突时拒绝。缺失的历史选择禁止回退到当前版本。

## 接受的妥协（诚实记录）

仅允许主分支的明确标签。需要独立 I/O 管控的物化视图历史准备、跨分支和四种系统表查询暂不开放。外部保留和真实标签读取尚需单独验收。

## 何时重新评估

当 SDK 支持可计量的元数据读取、平台具备对应权限检查，或跨角色授权可以绑定分支身份时，逐项重新评估。
