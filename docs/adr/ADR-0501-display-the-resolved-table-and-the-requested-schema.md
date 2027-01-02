---
id: ADR-0501
title: "Display the resolved table and the requested schema"
domain: [provider-spi]
status: active
supersedes: []
superseded-by: null
date: 2027-01-01
provenance:
  - "discussion: 2026-12-31 Hive discovery and SHOW CREATE"
  - "reference: Trino 484 ShowQueriesRewrite, HiveMetadata, TrinoHiveCatalog and ThriftMetastoreUtil"
related: [ADR-0351, ADR-0488, ADR-0489, ADR-0500]
code-anchors:
  - "novarocks/catalog/service/src/command/show_create.rs (table, schema)"
  - "novarocks/catalog/service/src/create_table_ddl.rs (render_table, render_schema)"
  - "novarocks/connector/hive/src/declaration.rs (format_name)"
  - "tests/system-test-runner/src/scenarios/hive_show_create.rs (Checks)"
---

## 问题

从 Hive 目录访问 Iceberg 表时，用户在来源目录找到表，实际定义却属于另一个目录。两个目录可以有不同的权限和库属性。仅按输入名字授权可能公开目标定义，额外要求能读所有列又会阻止有权查看定义的表所有者。

## 裁决

表清单沿用来源名字。信息模式和 JDBC 在来源名下展示目标可见的列，按过滤后的顺序编号。Hive 普通表的分区列标注为 `partition key`。元数据表上同名的列没有这一标注。列清单可以跳过单个加载或解释失败的对象，直接点名查看时保留原错误。服务失败仍沿错误路径返回。

协调器按语句取得目录绑定。展示建表语句时沿既有转发路径找到目标，在实际目录对目标对象检查 `ShowCreateTable`，不要求额外的列读取权限。展示建库语句时在点名目录确认库存在，检查 `ShowCreateSchema`，再取库定义。两者均执行系统和目录的访问控制。缺库与拒绝访问分别报告。

Connector 解释展示属性，目录服务把结果交给 SQL 打印器。Hive 从同一份表定义取非隐藏列、嵌套字段、注释、分区与投影属性，按输出格式和序列化类识别写入格式。外部表可以公开位置，不直接输出任意 HMS 参数。Iceberg 保留自己的默认值、分区与版本信息。库位置与可选所有者按对应目录实现取得，Hive 文件规则中的所有权用于授权，不生成库所有者声明。

## 影响与验证

两个命令各返回一行一个 `varchar` 字段，列名为 `Create Table` 或 `Create Schema`。客户端按列名或唯一字段取值。MySQL 原生连接及视图展示维持各自的契约。

`connector/hive-show-create` 在独立的协调器与三个 Worker 上切换用户，核对来源可见性、列序号、缺失和拒绝、双向转发及原生响应。打印器测试重新解析带引号的标识符和文本。Iceberg 既有 SQL 断言继续检查变更后的定义内容。
