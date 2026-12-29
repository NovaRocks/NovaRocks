---
id: ADR-0441
title: "Validate statements at the authorized analysis boundary"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes: []
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 EXPLAIN validation and INSERT target admission"
code-anchors:
  - "novarocks/query/statements/src/sql/trino_admission/explain.rs (admit_request)"
  - "novarocks/query/statements/src/service/compiler/async_explain.rs (prepare_explain_async)"
  - "novarocks/query/table-write/src/explain_insert.rs (bind)"
  - "novarocks/query/table-write/src/actions/insert_action.rs (resolve_insert_target)"
  - "novarocks/connector/iceberg/src/commit/write_preparation.rs (insert_intent_support_denial)"
---

## 问题

校验一条可能读写外部表的 SQL 时，哪些事实必须取得，在哪一步可以给出结论？

## 背景与执行事实

`EXPLAIN (TYPE VALIDATE)` 回答当前身份、会话和目录下的语义问题。解析只能说明文法成立。语义分析还要解析名称、绑定表达式、检查访问权限。INSERT 需要知道目标声明、可写分支、缺省值、目标过滤以及赋值后的类型。Connector 在准备阶段就能从表元数据判断这些限制，打开写会话则会引入独立的清理与提交责任。

| 入口 | 负责的事实 |
|---|---|
| `admit_request` | 首个 TYPE 和首个 FORMAT、有效语句的来源和本层 USING 参数 |
| `prepare_explain_async` | 查询分析、视图和策略授权、目录观察的封存及访问收尾 |
| `resolve_insert_target` | 按目录名保存首次代次，规划 pin 保留实际目标 |
| `insert_intent_support_denial` | 原表版本与目标引用是否支持追加 |
| `explain_insert::bind` | 用原会话、实参和目标赋值声明绑定并授权源查询 |

## 考虑过的选项

- **只解析或描述输出列（设计否决）**。能复用一部分名称与类型处理，但无法证明当前实参、源表访问和目标策略均已通过。
- **生成完整计划再丢弃（设计否决）**。可以复用文本计划入口，却让校验依赖 Worker、优化和运行期能力。试写后回滚还会产生外部效果。
- **复用授权分析（采用）**。沿用 Trino 484 的语义校验边界。保留正常的参数求值与授权，仅在解释用途需要计划时继续规划。

## 裁决

1. **一次准入**。用外层原始请求选择资源组。按内部 EXECUTE 的定义或字面量确定错误位置与实参。行数和版本选择所需的上下文计算沿用原语句资源。
2. **同一目录代次**。目标、策略和源共享语句目录绑定。目标的限定名只用于定位写入目标。检查目标权限之后，Connector 在写入声明阶段拒绝标签与缺失分支，空表允许首次写 main。提交时仍检查当前元数据。
3. **在授权完成处返回**。校验不创建写会话、不要求 Worker、不运行物理计划。先按原责任收尾，再交付一行 `Valid boolean`。错误沿原通道返回，不能折成布尔假值。后续语句重新取得自己的授权。

## 接受的妥协（诚实记录）

校验仍可能访问远程目录、检查视图或执行必要的常量求值。通过校验无法保证之后的资源、文件内容、提交冲突或行级断言都满足要求。保留查询与写入各自的分析入口，新增赋值规则时需要同时核对只读声明与写会话最终签署的声明。

## 何时重新评估

当新增写入类型必须打开会话才能决定赋值、权限或引用可写性时，先评估能否把这些事实移到只读声明。若产品要求检查执行可行性，另行明确 Worker、存储和外部副作用的范围。
