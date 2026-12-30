---
id: ADR-0465
title: "Track MySQL row effects before publication"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2026-12-30
provenance:
  - "discussion: 2026-12-30 MYSQL-8 row-level DML"
related: [ADR-0217, ADR-0335, ADR-0420, ADR-0459, ADR-0464]
code-anchors:
  - "novarocks/connector/mysql/src/write/command.rs (render)"
  - "novarocks/connector/mysql/src/write/keyed.rs (SignedTarget)"
  - "novarocks/query/table-write/src/execution/mutation_async.rs (complete_command)"
  - "novarocks/query/statement-context/src/statement_usage.rs (StatementWriteEffects)"
---

## 问题

目标表中既有 `A` 又有 `A `，MySQL 的排序规则可能把它们视作相同。查询可以先取两行再过滤，DELETE 一旦多删就无法靠后置过滤修复。多个写端分批提交时，后批失败还可能使成功回执缺失。

## 背景与执行事实

[Trino 484 的 MySQL 合并写入](https://github.com/trinodb/trino/blob/484/plugin/trino-base-jdbc/src/main/java/io/trino/plugin/jdbc/JdbcMergeSink.java)按动作处理旧键和新值。[JDBC 写端](https://github.com/trinodb/trino/blob/484/plugin/trino-base-jdbc/src/main/java/io/trino/plugin/jdbc/JdbcPageSink.java)分批提交。ADR-0464 的确认后导入只能控制暂存行，无法阻止另一连接观察已提交的更新。

## 考虑过的选项

全部交给 MySQL 会把预筛扩大为修改。全部按键执行则会让无主键表失去精确条件下的整句修改能力。只凭成功写端的提交片段报告结果，会遗漏首批成功后失联的写端。

## 裁决

1. FE 先检查身份、目标列和行策略。允许直接执行时，按原始条件的完整真值集合生成参数化命令。任一条件只适合预筛、赋值需要读原行或策略要求本地判断时，必须在发送前选择按键路径或拒绝。命令出错后不重发。TRUNCATE 使用独立权限和无计数完成。
2. 按键修改需要显式开启 `non_transactional_merge`。扫描保留完整原主键，按键序独立于可见列传递。按原键和匹配动作判重，按子句序号选择赋值，更新主键也用旧值定位。无损表示不可用时写前拒绝。普通 INSERT 只列指定列，MERGE 插入完整行。
3. 更新和删除直接分批执行。`non_transactional_insert` 独立决定普通 INSERT 与 MERGE 插入是否直接提交。关闭时沿用 ADR-0464 的成功写端筛选，开启时 CTAS 先写独立表再改名，目标被占用时不能覆盖。配置默认均关闭。
4. 写端在任务状态中累计已确认和结果不明的行数，FE 对同一任务的重报只取累计进度。已派发写任务缺少可信终态时单独记录失联。失败时保留原错误和禁止重试提示。成功计数继续由原命令或完整写入计算提供，暂存操作不计作业务效果。

## 后果

整句不具有跨写端的回滚保证。当前批回滚不能抵消先前提交，非事务表还可能保留本批中的行。连接丢失或任务失联时不能由最后一次进度推算精确的最终行集，需在远端核查。默认 CTAS 提前公开目标的风险仍见 ADR-0464。
