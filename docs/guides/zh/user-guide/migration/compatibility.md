<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# 按 Trino 484 的名称定位差异

[迁移入口](README.md) · [结果核对](results.md) · [表和配置](cutover.md)

下表按 Trino 484 同版文档和代码核对源端，目标为本手册对应的 NovaRocks，默认以原生 FE、BE 和 Iceberg REST 为例。结果页和切换页给出目标端预期。涉及实际源端数据、客户端和外部权限的项目，应在原部署对相同输入再做一次对照。

## 按主题查原名

| 在脚本或配置中看到 | 对照入口 |
|---|---|
| UNNEST、WITH ORDINALITY、LATERAL、NEAREST、ROW 展开、ANY / SOME / ALL、GROUP BY AUTO、PIVOT、TABLESAMPLE、MATCH_RECOGNIZE、窗口 DISTINCT | [查询、分组与分析](queries.md) |
| regexp_like、regexp_split、regexp_extract、regexp_replace、regexp_count、regexp_position、JSON_TABLE、format、sequence、exclude_columns、摘要、空间与 IP 类型、WITH FUNCTION、CREATE FUNCTION | [函数、类型与表达式](expressions.md) |
| Hive、HMS、Glue、Paimon、Parquet、ORC、Avro、sorted_by、optimize、table_changes、元数据表 | [数据源、存储与运维](lake.md) |
| CREATE OR REPLACE TABLE、CTAS、LIKE、ALTER VIEW、UPDATE、MERGE、DELETE、START TRANSACTION | [建表、数据变更与事务](writes.md) |
| Trino CLI、JDBC、Python、HTTP、PREPARE、EXECUTE、EXPLAIN | [应用接入](clients.md) |
| GRANT、REVOKE、SET ROLE、SET SESSION、资源组与限额 | [配置与权限](governance.md) |

**怎么看目标状态。** “完全支持”只限所列形式。“有条件支持”要核对类型、对象和部署条件。“语法相同但行为不同”要比较实际结果。“接受设置但无执行效果”不能满足依赖该设置的作业。不支持的操作有些可在限定输入下改写，有些没有等价替代。NovaRocks 特有的能力须单独配置。暂停、两端共同限制和未经验证的组合另列，不把它们归作两端差异。

## 先按原语句和函数查找

| 原应用中的名字 | 目标状态 | 迁移动作 |
|---|---|---|
| [SELECT、VALUES、JOIN](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/sql/select.md) | 示例用法相同 | 从 [SELECT](../sql-statements/select.md) 找到对应子句。按[连接键重复与 NULL](../sql-statements/join.md)先算行数 |
| `ORDER BY ASC`、`ORDER BY DESC`、`LIMIT` | 两端均默认 NULLS LAST | 对照[分页入选值](results.md#先确定哪几行会入选)，并列行还要约定取舍。旧版行为见[升级说明](README.md#升级后核对依赖排序的结果) |
| `FETCH FIRST ... WITH TIES`、`INTERSECT ALL`、`EXCEPT ALL` | 不支持原写法 | [保留并列和重复次数](queries.md#窗口分页和集合)。去掉 ALL 可能改变收入或计费 |
| 独立或关联数组 `UNNEST … WITH ORDINALITY` | 支持 | [位置与空数组](results.md#窗口与数组序号) |
| `= ANY` | 不支持且有替代（限所列输入） | [按输入限制改写](results.md#量词与空值)。只有能保持空值和行数的场景才能切换 |
| 窗口 `FILTER` | 两端共同限制 | [条件求和](results.md#窗口与数组序号)可在聚合参数中用 CASE |
| `COUNT(DISTINCT x) OVER (...)` | 两端均支持单实参 | 保留原窗口帧，按[累计与滚动去重计数](../functions/window-frame.md#累计与滚动去重计数)核对重复值和 NULL |
| [json_extract_scalar](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/functions/json.md) | <!-- ref:function (json, jsonpath) / (varchar(x), jsonpath) -->`json_extract_scalar` 已安装 | [JSON 与 VARCHAR 两种输入](../functions/json.md#json_extract_scalar)均返回文本，注意宽度和路径 |
| [json_extract](../functions/json.md#json_extract) | 支持 JSON 和 VARCHAR 输入，返回 JSON | [同一文档的两种提取方式](results.md#json_extract-和-json_extract_scalar)可用于核对数组、字符串引号与缺失路径 |
| [TIMESTAMP(p)](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/language/types.md)、DECIMAL | 受表达式、传输和表类型约束 | 核对[小数秒](results.md#时间精度)和[金额舍入](../sql-language/conversion.md)，区分列精度和显示精度 |
| [CREATE TABLE LIKE](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/sql/create-table.md) | 受限 | [复制一张表](cutover.md)，核实属性、格式版本和初始行数 |
| [Iceberg](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/connector/iceberg.md) 的 HMS 写入、修改表数据 | HMS 只读，REST 的行级写另有版本条件 | 按 [Catalog 要求](../connectors/iceberg/catalog.md)选择部署，查 [UPDATE](../sql-statements/update.md)、[MERGE](../sql-statements/merge-into.md) 的目标条件 |
| `EXPLAIN` 的输出及执行统计 | 受限并有目标特有字段 | 先查[支持的格式](../sql-statements/explain.md)，用[同一结果读计划](../performance/walkthrough.md)。外部解析工具需按目标格式适配 |

## 连接、设置和权限

| 原来的入口 | 目标状态 | 必须确认的边界 |
|---|---|---|
| [CLI 484](../clients/cli.md)、[JDBC 484](../clients/jdbc.md)、Trino HTTP | 本机基础连接实测可用 | 将 server 指向 FE。核对 user、Catalog、Schema、时区、预编译和 [NULL、终页与取消](../clients/pages.md)。外部网关和认证方法按实际组合验收 |
| [task.concurrency](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/admin/properties-task.md)、`task_concurrency` | <!-- ref:config config.properties -->`task.concurrency` 不支持<br><!-- ref:session 系统 -->`task_concurrency` 无执行效果 | 依次查[配置矩阵](../configuration/config-support.md)和[同名区别](../configuration/lookup.md#taskconcurrency-和-task_concurrency)。连接池自动发送的属性也需排查 |
| `novarocks_pipeline_dop`、`novarocks_explain_detail` | NovaRocks 特有 | 分别影响[并行度](../configuration/session-usage.md#novarocks_pipeline_dop)和[计划显示](../configuration/session-usage.md#novarocks_explain_detail)。不可逐字转给原集群 |
| `catalog/*.properties`、存储凭据 | 按角色安装 | FE 列目录成功后仍要验证每个 BE 的[文件访问](../storage/verify.md)和写入条件 |
| Paimon | 暂停 | 配置保留，当前[目录与读取](../connectors/paimon.md)不能作为上线依赖 |
| `GRANT`、`REVOKE`、`SET ROLE` 与查询隔离 | 没有等价的 SQL 授权链路 | 查[身份验证](../security/access.md)。无法兑现当前权限和审计要求时停止切换 |

未列出的源端扩展先查[语句入口](../sql-statements/README.md)、[函数签名](../functions/index.md)和[会话状态](../configuration/session.md)。找不到对应项时，保留原始调用、输入类型和首个报错，按未验证处理。
