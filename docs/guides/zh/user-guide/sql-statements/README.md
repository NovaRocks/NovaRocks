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

# SQL 语句索引

[SELECT 和子句](select.md#语法与适用范围) · [TABLE 整表查询](table.md) · [VALUES 构造数据](values.md) · [JOIN 选型](join.md#选择连接形式) · [集合运算](query-forms.md#集合运算的规则)

[用户手册](../README.md) · [表达式和类型](../sql-language/README.md) · [迁移限制](../migration/README.md)

只有本地实例时，可以直接运行 [SELECT 查询](select.md)和 [JOIN 与匹配行数](join.md)中的例子。它们用 `VALUES` 提供数据，无需配置 Catalog。

本页的建表和写入示例使用可写的 Iceberg REST Catalog `lake`。下方 `demo_shop` 是示例名称，先换成本次独占的新名称。不要替换或清理已有表。Hive Metastore 只读，其他写入限制见 [Iceberg 版本表](../connectors/iceberg/README.md)。

| 任务 | 入口 |
|---|---|
| 合并查询、排除名单、汇总明细和小计、递归或翻页 | [子查询、集合运算与多级汇总](query-forms.md) |
| 逐层查找对象、查看系统表、排查会话状态和不支持的命令 | [元数据与会话](metadata.md) |
| 在视图与结果表之间选择，验证源表变化的影响 | [普通视图、CTAS 和物化视图](views.md) |

## 定义和维护对象

| 语句 | 什么时候使用 |
|---|---|
| [CREATE CATALOG](create-catalog.md) | 登记开发目录 |
| [DROP CATALOG](drop-catalog.md) | 撤销开发目录 |
| [CREATE SCHEMA](create-schema.md) | 建命名空间 |
| [DROP SCHEMA](drop-schema.md) | 清理命名空间 |
| [CREATE TABLE](create-table.md) | 按列或LIKE建空表 |
| [CREATE TABLE AS](create-table-as.md) | 保存查询结果 |
| [ALTER TABLE](alter-table.md) | 改列改属性及调用表过程 |
| [COMMENT ON](comment-on.md) | 维护注释 |
| [DROP TABLE](drop-table.md) | 删除表 |
| [CREATE BRANCH](create-branch.md) | 建快照分支 |
| [DROP BRANCH](drop-branch.md) | 移除分支 |
| [CREATE VIEW](create-view.md) | 保存查询定义并选择执行权限 |
| [ALTER VIEW](alter-view.md) | 转让 DEFINER 视图的所有者 |
| [DROP VIEW](drop-view.md) | 删除普通视图 |
| [CREATE MATERIALIZED VIEW](create-materialized-view.md) | 建结果存储 |
| [REFRESH MATERIALIZED VIEW](refresh-materialized-view.md) | 更新结果 |
| [ALTER MATERIALIZED VIEW](alter-materialized-view.md) | 调整物化视图或维护其存储 |
| [DROP MATERIALIZED VIEW](drop-materialized-view.md) | 删除物化视图 |

## 写入和改变数据

| 语句 | 什么时候使用 |
|---|---|
| [INSERT INTO](insert-into.md) | 从这里开始五步演练，按列顺序追加三笔订单 |
| [UPDATE](update.md) | 修正一笔订单金额 |
| [MERGE INTO](merge-into.md) | 用第二张表修改已有订单并添加新订单 |
| [DELETE](delete.md) | 省略 WHERE 仍受行过滤约束，有列掩码时拒绝 |
| [TRUNCATE TABLE](truncate-table.md) | **有 DELETE 权限即可清空整表，含不可见行** |

## 发现对象与检查定义

| 语句 | 什么时候使用 |
|---|---|
| [SHOW CATALOGS](show-catalogs.md) | 查看当前能发现的目录 |
| [SHOW SCHEMAS](show-schemas.md) | 按目录查找命名空间 |
| [SHOW TABLES](show-tables.md) | 列举命名空间内的对象 |
| [SHOW COLUMNS](show-columns.md) | 按名字过滤表的字段 |
| [DESCRIBE](describe.md) | 核对字段次序与 SQL 类型 |
| [SHOW FUNCTIONS](show-functions.md) | 核对同名函数的不同重载 |
| [SHOW CREATE SCHEMA](show-create-schema.md) | 取得库的定义和位置 |
| [SHOW CREATE TABLE](show-create-table.md) | 取得外部表的结构和属性 |
| [SHOW CREATE VIEW](show-create-view.md) | 核对定义、注释和 SECURITY 模式 |
| [SHOW CREATE MATERIALIZED VIEW](show-create-materialized-view.md) | 核实物化视图的存储和过期策略 |
| [system 与 information_schema](system-tables.md) | 按表查列名和类型 |

## 统计和执行计划

| 语句 | 什么时候使用 |
|---|---|
| [SHOW STATS](show-stats.md) | 区分列统计和全表行数 |
| [ANALYZE](analyze.md) | 收集并发布表统计 |
| [EXPLAIN](explain.md) | 查看计划并保留原数据 |
| [EXPLAIN ANALYZE](explain-analyze.md) | 运行查询并读取实际统计 |

## 会话设置

| 语句 | 什么时候使用 |
|---|---|
| [USE](use.md) | 改变未限定名称的查找位置 |
| [SHOW SESSION](show-session.md) | 对照当前值和默认值 |
| [SET SESSION](set-session.md) | 覆盖后续语句使用的属性 |
| [RESET SESSION](reset-session.md) | 撤销连接中的一项覆盖 |
| [SET TIME ZONE](set-time-zone.md) | 设置后续请求的会话时区 |

## 预编译和管理

| 语句 | 什么时候使用 |
|---|---|
| [PREPARE](prepare.md) | 保存带位置参数的语句 |
| [DESCRIBE INPUT](describe-input.md) | 按序号检查预编译参数 |
| [DESCRIBE OUTPUT](describe-output.md) | 检查预期返回列 |
| [EXECUTE](execute.md) | 给已保存的语句绑定值 |
| [EXECUTE IMMEDIATE](execute-immediate.md) | 一次传入 SQL 文本和值 |
| [DEALLOCATE PREPARE](deallocate-prepare.md) | 从连接中移除名字 |
| [CALL](call.md) | 请求取消自己正在运行的查询 |

## CREATE SCHEMA、CREATE TABLE 和 INSERT

```sql
CREATE SCHEMA lake.demo_shop;
CREATE TABLE lake.demo_shop.sales (
  region VARCHAR, amount INTEGER
) WITH (format_version = 3);
INSERT INTO lake.demo_shop.sales (region, amount)
VALUES ('Asia', 100), ('Europe', 200), ('Asia', 300);
```

`CREATE TABLE` 声明空表。需要把查询结果写成新表时用 `CREATE TABLE … AS SELECT …`，要求 Catalog 支持暂存创建。复制已有列定义可用 `CREATE TABLE … (LIKE …)`，具体限制看[建表与复制列](create-table.md#选择定义方式)。`IF NOT EXISTS` 不能检查现存表的结构。替换建表 `CREATE OR REPLACE TABLE` 及对应 CTAS 返回 `NOT_SUPPORTED`。

INSERT 可以接 VALUES 或 SELECT。指定列清单时按位置对应，核对目标类型、必填约束和[列默认值](../connectors/iceberg/default-values.md)。示例写入三行。

## SELECT

```sql
SELECT region, sum(amount) AS revenue
FROM lake.demo_shop.sales
WHERE amount > 0
GROUP BY region
ORDER BY region;
```

WHERE 先筛行，GROUP BY 按区域汇总，ORDER BY 保证输出顺序。示例得到 Asia 400、Europe 200。

| 想做什么 | 参见 |
|---|---|
| 从三笔交易开始，做一份带异常笔数和目标的月报 | [核对月度销售达成率](monthly-sales.md) |
| 只统计满足条件的订单，或筛掉总额不足的地区 | [WHERE 和 HAVING](select.md#where-筛选明细having-筛选分组) |
| 取前几笔、合并两批数据或去重 | [排序和 LIMIT](select.md#排序后取前几行) · [DISTINCT 和 UNION](select.md#去重与合并) |
| 保留没有交易的地区，排查连接后金额翻倍 | [LEFT JOIN 和 EXISTS](join.md) |
| 查询表的历史版本 | [FOR VERSION AS OF](../connectors/iceberg/time-travel.md) |

## ALTER TABLE

```sql
ALTER TABLE lake.demo_shop.sales ADD COLUMN channel VARCHAR;
ALTER TABLE lake.demo_shop.sales RENAME COLUMN channel TO source_name;
ALTER TABLE lake.demo_shop.sales DROP COLUMN source_name;
```

示例在专用表上新增、改名并移除一列。原有行的新增列初始值为 NULL。还可按[字段演进](../connectors/iceberg/schema-evolution.md)变更列类型、解除 NOT NULL 或修改表属性。[表改名、带存在条件的列操作和带 WHERE 的表过程](alter-table.md#选择动作)均不支持。现有列的 SET DEFAULT 和 DROP DEFAULT 不支持。

`ALTER TABLE t EXECUTE 过程名(参数)` 对指定表调用过程。按[表过程速查](../connectors/iceberg/README.md#表过程速查)选择文件维护、登记 Parquet、调整列、修改属性或管理标签的入口。物化视图通过[公开名](alter-materialized-view.md#手动维护-iceberg-存储)执行四项文件维护过程。单独使用 `EXECUTE` 时执行的是预编译语句。

## SHOW 和 ANALYZE

```sql
SHOW CATALOGS;
SHOW SCHEMAS FROM lake;
SHOW TABLES FROM lake.demo_shop;
SHOW COLUMNS FROM lake.demo_shop.sales;
SHOW CREATE TABLE lake.demo_shop.sales;
ANALYZE lake.demo_shop.sales;
SHOW STATS FOR lake.demo_shop.sales;
SHOW FUNCTIONS LIKE 'count';
SHOW SESSION LIKE 'enable_dynamic_filtering';
```

从上到下确认可见范围、列与原始定义，再收集和查看统计。ANALYZE 会执行计算并可能写入统计，只在有写权限的测试表上运行。SHOW STATS 使用普通表名，查询和带版本的表引用不支持。SHOW CREATE 还适用于 VIEW、MATERIALIZED VIEW，不适用于 SCHEMA 或 FUNCTION。

## EXPLAIN 和 EXPLAIN ANALYZE

```sql
EXPLAIN SELECT sum(amount) FROM lake.demo_shop.sales;
EXPLAIN ANALYZE SELECT sum(amount) FROM lake.demo_shop.sales;
```

EXPLAIN 给出计划，可能访问元数据，不运行这条读取查询。EXPLAIN ANALYZE 会实际执行查询，返回规划和执行耗时、行数及算子指标。此处聚合输出一行，实际和值可单独执行 SELECT 核对为 600。还可对[部分 DELETE](../connectors/iceberg/dml.md)和物化视图刷新使用普通 EXPLAIN。不要把 EXPLAIN ANALYZE 当作任意写语句的预览工具。

## 会话与预编译

在同一 CLI 连接中运行。连接会保留服务端返回的会话和预编译信息，独立的 HTTP 请求需由客户端维护相应请求头。

```sql
PREPARE p FROM SELECT CAST(? AS INTEGER) + 1 AS next_value;
DESCRIBE INPUT p;
DESCRIBE OUTPUT p;
EXECUTE p USING 41;
DEALLOCATE PREPARE p;
EXECUTE IMMEDIATE 'SELECT ? + 1' USING 41;
SET SESSION enable_dynamic_filtering = false;
SHOW SESSION LIKE 'enable_dynamic_filtering';
RESET SESSION enable_dynamic_filtering;
SET TIME ZONE 'UTC';
```

两个 EXECUTE 都返回 42。`DESCRIBE INPUT` 的类型信息可能为 unknown。使用 `USE lake.demo_shop` 改变默认 Catalog 和 Schema，`SET SESSION` 和 `RESET SESSION` 只改变当前会话的属性。UTC 示例影响后续时间语义。

## 更多语句和适用条件

| 语句族 | 形式和限制 |
|---|---|
| UPDATE、DELETE、MERGE INTO、TRUNCATE TABLE | [变更数据](../connectors/iceberg/dml.md)。UPDATE 与 MERGE 支持 V2 主分支和 V3。[有行过滤时](delete.md#按两种身份核对三笔订单)，不带 WHERE 的 DELETE 只删可见行，TRUNCATE 会清空全表。 |
| CREATE BRANCH、DROP BRANCH | [分支写入](../connectors/iceberg/branches-and-tags.md)。可用 `CREATE BRANCH dev IN TABLE t`。列举引用请查[元数据表](../connectors/iceberg/metadata-tables.md)，SHOW BRANCHES 和 FAST FORWARD 不支持。 |
| CREATE VIEW、ALTER VIEW、SHOW CREATE VIEW、DROP VIEW | 缺省为 SECURITY DEFINER。用 SET AUTHORIZATION 更换所有者，切换模式用 CREATE OR REPLACE VIEW。普通视图不支持 ALTER VIEW RENAME 或 REFRESH。 |
| CREATE、REFRESH、ALTER、DROP MATERIALIZED VIEW | [创建与刷新](../connectors/iceberg/materialized-views.md)。刷新从执行用户开始检查源对象权限。SET AUTHORIZATION 可更换所有者，不改变刷新身份。ALTER 的重命名、属性设置受定义和 Catalog 限制。通过 [ALTER MATERIALIZED VIEW EXECUTE](alter-materialized-view.md#手动维护-iceberg-存储) 整理文件、合并清单、过期快照或清理孤儿文件。 |
| COMMENT ON | 可对 TABLE、COLUMN 和 MATERIALIZED VIEW 注释，如 `COMMENT ON TABLE lake.demo_shop.sales IS 'demo'`。普通表和列不能用 IS NULL 清除。见[对象差异](comment-on.md#语法)。不支持普通 VIEW。 |
| CREATE CATALOG、DROP CATALOG | [开发构建动态目录](../configuration/catalogs.md#开发动态目录)专用。发布构建部署角色文件。DROP CATALOG 不支持 CASCADE。 |
| CALL | 只调用已注册的过程。例如 `CALL system.runtime.kill_query('查询ID')` 会中止目标，请限于自己有权停止的查询。部分维护任务有特定入口，见[物化视图运维](../administration/mv-management-continuation.md)。 |
| DROP TABLE、DROP SCHEMA | 先删除依赖视图和本次创建的表，再删除空 Schema。不要对共享命名空间用 CASCADE。 |

## 清理示例

如果创建了上表中的 v，先删除它。确定对象属于本次实验后再执行。

```sql
DROP TABLE lake.demo_shop.sales;
DROP SCHEMA lake.demo_shop;
```

## 判断一个入口是否可用

先区分 SQL 文法、语句准入和目标对象。`PREPARE`、`EXECUTE`、`EXECUTE IMMEDIATE`、`DESCRIBE INPUT`、`DESCRIBE OUTPUT` 和 `DEALLOCATE PREPARE` 在处理普通语句前单独解析来源，绑定后的实际 SQL 还要通过自身的能力检查。`ALTER TABLE … EXECUTE` 采用表过程的参数和权限。

`SHOW CREATE FUNCTION` 和 `SHOW BRANCHES` 不可用。查目录用 [SHOW SCHEMAS](show-schemas.md)，查函数用 [SHOW FUNCTIONS](show-functions.md)，查分支用 [Iceberg 元数据表](../connectors/iceberg/metadata-tables.md)。事务、角色、授权和自定义函数的范围见[执行边界](metadata.md#识别执行边界)。
