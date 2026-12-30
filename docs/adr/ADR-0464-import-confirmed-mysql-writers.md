---
id: ADR-0464
title: "Import confirmed MySQL writers"
domain: [provider-spi]
status: active
supersedes: [ADR-0021]
superseded-by: null
date: 2026-12-30
provenance:
  - "discussion: 2026-12-30 MYSQL-7 staged writes"
related: [ADR-0217, ADR-0335, ADR-0453, ADR-0459]
code-anchors:
  - "novarocks/connector/mysql/src/write/control.rs (Control, Receipts)"
  - "novarocks/connector/mysql/src/write/stage.rs (Stage, Command)"
  - "novarocks/connector/mysql/src/write/ctas.rs (Publication)"
  - "novarocks/query/table-write/src/actions/ctas_action.rs (unsealed_write_disposed)"
---

## 问题

MySQL 连接只在当前角色上可用。多个 Worker 如何写同一个目标，并让语句在收齐结果后决定哪些行可见？如果 CTAS 的目标提前可见，失败时又能删除哪些对象？

## 背景与执行事实

[Trino 484 的 JDBC 写入](https://github.com/trinodb/trino/blob/484/plugin/trino-base-jdbc/src/main/java/io/trino/plugin/jdbc/BaseJdbcClient.java)让多个写端通过共享表交付数据，最后用成功标识筛选。MySQL 连接私有的临时表不能在其他连接上读回。普通表 DDL 的可见性也独立于稍后的最终导入。

## 考虑过的选项

直接写入已有目标可省一次复制，但每批提交均对外可见。把全部源行交给 FE 则会增加数据搬运并限制并行度。只在失败时检查新表是否为空也无法保护并发写入，检查后仍可能有新提交。

## 裁决

1. FE 的 INSERT 由目标目录的写入能力准入。Iceberg 继续沿用原文件发布，MySQL 使用共享暂存表。StarRocks 没有注册写入能力。目录控制面声明 DDL 能力、目标参数和分批配置。FE 按完整目标检查权限和策略，保留指定列的顺序。省略列由远端应用默认值。无法验证依赖缺列的行策略时，准备阶段就失败。只在源查询通过检查后准备已有表的副本。
2. 写阶段按轮转分发，任务上限和实际成员共同决定并行度。每个写端使用角色本地目录连接，复用一条单行预备语句，整批和尾批提交。写端把同一个标识写入每行，完成后通过提交片段返回该标识。原 Root 必须完整交付，缺少片段不影响 FE 对已知共享对象的清理责任。
3. FE 收齐且确认生产结果后，按集合写入标识辅助表，用 `EXISTS` 执行一条列名明确的 `INSERT … SELECT`。暂存行数依然用于写集证明。命令行数取自最终导入的成功应答，辅助对象的写入不计入业务行数。
4. CTAS 的准备回执注明正式表已可见。只有本次明确创建的目标可以补偿。创建冲突及创建结果未知均不能授权删除。导入前失败或 InnoDB 明确拒绝导入时，分别尝试清理辅助表、暂存表和本次新建的正式表。导入可能部分生效、应答丢失或明确成功后保留正式表。原始失败和清理结果分别保留，未收到应答的导入与删除都不重发。

## 后果

CTAS 的空表窗口允许其他会话写入。这些写入可能随补偿删除一起丢失。权限不足会留下对象，进程崩溃后也需要人工核对。GTID 关闭时按空查询创建副本，其他模式使用 LIKE，默认值、主键和自增列可能在不同阶段触发错误。详见 [MySQL 目录操作指引](../guides/zh/user-guide/connectors/mysql.md#建表和写入)。
