---
id: ADR-0455
title: "Map display IDs once per distributed plan"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes: []
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 Distributed EXPLAIN JSON, display identity and warning replay"
code-anchors:
  - "novarocks/sql/planner/src/explain/distributed_json/identity.rs (DisplayIndex)"
  - "novarocks/sql/planner/src/explain/distributed_json/fragment.rs (DistributedJson)"
  - "novarocks/sql/planner/src/explain/distributed_json/facts.rs (Facts)"
  - "novarocks/query/statements/src/completion_custody.rs (json_in)"
  - "novarocks/query/trino-http/src/envelope.rs (set_logical_deprecation)"
---

## 问题

分布式计划包含多个片段，各片段可以复用局部节点号。如何让整份计划、单片段和算子归属共用一组可反查的编号，同时保留原执行计划与权限边界？

## 背景与执行事实

[Trino 484 的计划表示](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/sql/planner/planprinter/NodeRepresentation.java)用节点的字符串编号连接展示信息。NovaRocks 的节点由片段号和局部节点号共同确定。结果列来自独立的结果端口，一个计算节点也可能对应多个执行算子。分片时仍能观察选定计算的局部成本和扫描绑定，单看执行载荷则难以还原读者有权看到的列名和条件。

## 考虑过的选项

- **按片段各自分配编号（设计否决）**。从另一片段或算子摘要回查时，局部编号可能指向不同计算。
- **复用文本计划（设计否决）**。文本省略了精确类型和部分结构，格式化后也难以区分已知零与未知成本。
- **共享原计划上的映射（采用）**。展示层记录两向关系和结果端口的来源。执行协议沿用原编号。

## 裁决

1. 只为本次展示按真实输入次序访问片段根及其子节点。同一复合键再次出现时复用编号并保留输入位置。结果端口单独登记为 Output，执行算子只关联真实节点。单片段与全计划共用映射。接收端用原边的源片段号连接，保留独立的排序计算。
2. 分片时记录每次实际扫描的公开表列、条件以及计算节点的局部估算。沿边的发送投影和接收映射关联符号，按语义类型输出。按 [ADR-0453](ADR-0453-explain-io-at-the-selected-scan-boundary.md) 使用原调用者的目录可见性。策略表达式须有独立的用户条件依据，优化后相等不能证明来源。无法公开必要事实时整句失败。
3. 成功结果沿原语句的窗口交付一格 JSON。有效的 LOGICAL 请求也展示分布式计划。协议层从成功结果取得弃用事实，编码数据页与成功终页时都计算警告所占字节。重放复用原响应。

## 接受的妥协（诚实记录）

编号仅在这一份计划内有效。跨请求对比仍需读计划结构。掩码、策略子查询或无法独立证明的条件可能使可执行的查询无法展示。一个单元格必须完整交付，超过原有行预算时直接返回资源错误。

## 何时重新评估

如果执行计划开始拥有显式输出节点、有序多路归并或跨片段统一编号，应直接采用这些执行事实。如果优化器能保留表达式的独立来源，可进一步缩小策略导致的拒绝范围。
