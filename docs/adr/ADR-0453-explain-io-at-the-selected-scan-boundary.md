---
id: ADR-0453
title: "Explain IO at the selected scan boundary"
domain: [sql-compiler]
status: active
supersedes: []
superseded-by: null
partially-supersedes: []
date: 2026-12-29
provenance:
  - "discussion: 2026-12-29 EXPLAIN IO, visibility and plan estimates"
code-anchors:
  - "novarocks/sql/planner/src/compiler/completion_driver.rs (connector_or_ready_step, resume_connector_read)"
  - "novarocks/sql/planner/src/planning/dml/source.rs (begin_insert_io)"
  - "novarocks/sql/planner/src/explain/io.rs (IoFacts)"
  - "novarocks/sql/planner/src/compiler/io_domain.rs (scan_constraint)"
  - "novarocks/sql/planner/src/optimizer/statistics.rs (SelectedEstimate)"
  - "novarocks/query/statements/src/preparation/access_checks.rs (check_plan_names)"
---

## 问题

怎样让调度程序从一条查询或 INSERT 得到真实的表依赖、过滤范围与估算，同时保证语句不会运行，也不会公开调用者看不到的事实？

## 背景与执行事实

按 [ADR-0454](ADR-0454-validate-statements-at-the-authorized-analysis-boundary.md) 完成绑定后，优化器仍可能消除扫描、引入策略子查询或选择已发布的物化视图。同一张表也可能被扫描多次。Connector 能精确吸收的谓词在后续分片时会离开引擎过滤，只有裁剪作用的提示则没有同等保证。

[ADR-0399](ADR-0399-report-planner-estimates-and-rule-costs-in-trino-form.md) 规定文本中的节点成本。IO 的读者还要知道完整根的成本。在选优之后，公共子表达式消除等局部改写会产生新的投影。扫描估算为零时，搜索仍可能采用非零下限。

## 考虑过的选项

- **遍历语法树（设计否决）**。难以复原改写后的实际输入和约束。
- **遍历完整的分布式计划（设计否决）**。过早要求分片与写者，精确吸收的条件也需要额外回溯。
- **在必要的只读协商后交付（采用）**。在同一次规划内取得选定的扫描，此时能同时看到过滤和协商结果。与 Trino 484 的 [IO 输出](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/sql/planner/planprinter/IoPlanPrinter.java) 对齐。

## 裁决

1. 查询与 INSERT 源各自复用原绑定、统计、当前 Worker 规模和读取端口。无读取和有读取的路径都在分片前结束。对每次读取按绑定与扫描实例收取事实，在移除精确谓词前求静态域的交集，最后按公开表、约束与估算去重。系统表只用声明。INSERT 用原目标的限定名，不打开写会话。
2. 从原用户条件独立取证，包括内连接的等值条件。策略参与时，必须能够用这些依据证明要显示的域。物化视图按发布时的公开投影还原名称。按原调用者过滤实际需要的表和列，必要事实受限时整条解释失败，保留原语句的权限错误。
3. 胜者提取保留根、扫描各自的累计估算，物理改写维护本地成本。已知零和未知分开，内存加总不能证明峰值。没有写根依据的 INSERT 将根的五项编码为字符串 `"NaN"`。沿原请求归还借用，交付一格以 Unicode 码点定长的 JSON。

## 接受的妥协（诚实记录）

只提取能表示成静态列域的部分。范围多时按类型简化，仍由原表达式决定查询结果。来源证据不足时可能拒绝显示调用者有权执行的语句。估算沿用本引擎模型，不能据此推断实际读取量或提交结果。

## 何时重新评估

如果 Connector 增加原过滤以外的表保证，或优化器提供可信的写入根与峰值内存估算，应在各自的事实来源补充取证和回归。
