---
id: ADR-0459
title: "Stream current MySQL reads"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 MySQL live reads and projection"
related: [ADR-0245, ADR-0292, ADR-0453, ADR-0458]
code-anchors:
  - "novarocks/connector/mysql/src/read.rs (Runtime, Table, Single)"
  - "novarocks/connector/mysql/src/read/codec.rs (ReadCompiler)"
  - "novarocks/connector/mysql/src/read/pages.rs (Provider, Pages)"
  - "novarocks/sql/planner/src/optimizer/rewrite/rules/column_pruning/prune_scan.rs (PruneScanColumns)"
---

## 问题

MySQL 提供实时表读取。怎样在分布式计划里交付每一行，既不把扫描重复派到多个 BE，也不依赖用户未选择的列？

## 背景与执行事实

现有扫描要求至少一个赋值。如果首列是含有 26 小时时长的 TIME，补选首列会令本应成功的行数查询在转换时报错。空表则不会触发行回调，仍需要核对返回列。查询注释的原始信息只在 FE 齐全。

## 考虑过的选项

- **设计否决**　把目录版本当作数据版本。同一目录下的两个扫描之间可能有其他事务提交。
- **成本否决**　将一张表切成主键区间并行读取。表和视图未必有这样的键，多连接也不能自然共享一致性视图。沿用 Trino 484 JDBC 默认的单 Split 方式。

## 裁决

1. FE 沿用原始元数据观察，在同一代目录内冻结远端原名、有序投影、转换和语句注释。读取标识区分扫描，选择摘要关联私有关系与公开事实。它们不能证明数据未变。执行配方不带连接地址、证书或口令。
2. Connector 通过规划事实声明一个独立的隐藏常量。仅在没有业务值需求时，裁剪规则给它分配新的列标识。该列不进入公开表定义。SQL 仅选择常量时每个远端行仍产生一行。按列计数保留实际列。
3. 单次读取只枚举一份工作。BE 首次轮询时用本地配置建立连接，交付之前核对结果列，按完整行分页。停止消费会丢弃未完成的操作，不继续排空或重试。正常完成时关闭连接。用户取消与远端实际退出分别观察。
4. 本阶段只承诺投影。引擎负责其余关系操作，按转换后的值求结果。真实远端视图按名称查询。

## 接受的妥协（诚实记录）

一张表的吞吐受一条连接限制。不同扫描没有共享快照。客户端断开时远端语句可能仍等待资源，须独立取证。双版本 SQL 和 System 场景保留显式资格，单测不能代替实测。

## 何时重新评估

加入谓词与聚合下推时按列比较转换前后的语义。实现查询凭据时重新审查身份隔离、元数据共享和执行访问。
