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

# 从 Trino 484 迁移建表和写入作业

[按原名查差异](compatibility.md) · [湖表与维护](lake.md) · [切换演练](cutover.md) · [订单更新与恢复](../connectors/iceberg/order-updates.md)

先选择可写的 Iceberg REST Catalog，记录目标表身份、版本、分支、策略和快照，在独占 Schema 内试验。每项先确认语句形式，再查 Connector 限制，最后核对实际提交和数据。能解析、EXPLAIN 成功或客户端返回 HTTP 200 都不足以确认写入。

## 创建空表还是复制数据

源端参考 [CREATE TABLE](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/sql/create-table.md) 和 [CREATE TABLE AS](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/sql/create-table-as.md)。Trino 对替换建表的支持也取决于 Connector。

| 旧脚本 | 当前处理 | 核对方法 |
|---|---|---|
| CREATE OR REPLACE TABLE、CREATE OR REPLACE TABLE AS SELECT | 两种形式都拒绝。可用独立新表装载和对账 | 不能保证原子替换。若上下游不能协同切换，不删原表 |
| LIKE 与显式列混排、多个 LIKE、INCLUDING PROPERTIES | 只接受单一 LIKE，可省略属性子句或写 EXCLUDING PROPERTIES | [复制两列](../sql-statements/create-table.md#示例)后行数为 0。逐项核实 NOT NULL、默认值、属性、版本、位置和历史，不能假定与原表相同 |
| CTAS 目标列别名列表、WITH NO DATA | 这两种形式都不接受。在 SELECT 内用 AS 指定列名。只建空表时显式写列或单一 LIKE | [CTAS](../sql-statements/create-table-as.md)会物化结果。零行 CTAS 仍可能留下已发布的空快照。查目标 UUID、行数和快照再决定是否继续 |
| IF NOT EXISTS | 发现同名表时可能直接结束 | 不能验证同名表就是本批创建，也不能替代首次失败后的核对 |

按[先复制定义，再复制行](cutover.md#先复制定义再复制行)演练。预期复制定义后 0 行，写入后两行，其中一笔金额为 NULL。保留 INSERT 前的状态作为中途失败对照。若第二步失败，已建的空表仍可见。不要按表存在判断复制完成。

## 改表、改视图与注释

- [ALTER TABLE](../sql-statements/alter-table.md#选择动作) 支持无条件改列名。表改名 `RENAME TO` 仅适用于[原生 Glue 基表](../connectors/iceberg/lifecycle.md#交接-glue-基表)。拒绝列操作的表级 `IF EXISTS`、`ADD COLUMN IF NOT EXISTS`、`RENAME COLUMN IF EXISTS` 和 `DROP COLUMN IF EXISTS`。重放前按实际表 UUID 和字段 ID 核实，不能单看名称。
- Trino [ALTER VIEW](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/sql/alter-view.md) 的 RENAME TO、REFRESH 在目标不可用。普通视图支持的[转让所有者](../sql-statements/alter-view.md)不会重命名或刷新定义。不能换成 REFRESH MATERIALIZED VIEW。重建定义会涉及所有者、受托权限与消费者，需逐一确认。
- [COMMENT ON](../sql-statements/comment-on.md) 拒绝普通 VIEW。普通表和列可写文本，不能用 IS NULL 清除。物化视图及其输出列可清除。分别读回公开定义和注释。

## 行变更条件

| 操作 | 能迁移的条件 | 不满足时 |
|---|---|---|
| UPDATE、MERGE | Trino 484 的 [Iceberg 写入检查](https://github.com/trinodb/trino/blob/484/plugin/trino-iceberg/src/main/java/io/trino/plugin/iceberg/IcebergMetadata.java#L3394-L3423)要求至少 V2，另受表状态等条件限制。NovaRocks 可直接写 V2 主分支或 V3 表，目标表不能带行过滤或列掩码 | 保留 V2 先试一条更新，核对影响行数和另一引擎读到的新值。需要命名分支或行血缘时再[评估格式升级](../connectors/iceberg/format-versions.md#版本升级) |
| DELETE | 主分支可做符合条件的整文件删除。行级处理要求 V2 或 V3，指定分支写入要求 V3。省略 WHERE 仍受行过滤限制 | 可以保留 LIKE、IN 和受支持的相关 EXISTS。用[含 NULL 的来源](../sql-statements/delete.md#用子查询筛选)核对 NOT IN 的删除范围 |
| TRUNCATE TABLE | 有 DELETE 权即可清空主分支，行过滤和掩码不能保护不可见数据 | 不允许改用 TRUNCATE 兜底。见[管理员与受限用户对照](../sql-statements/delete.md#按两种身份核对三笔订单) |
| 关联更新、多条 WHEN | [MERGE](../sql-statements/merge-into.md) 可以直接使用带列别名的 VALUES，并像 Trino 一样[按顺序选择首个适用的 WHEN](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/sql/merge.md)。UPDATE 不接受 FROM | 可以在同一句中更新和删除。多个来源命中同一行的不同 UPDATE 时会留下多个结果。NovaRocks 为这些结果各分配一个新的 V3 行 ID，迁移时请按业务列核对 |

直接使用 [MERGE 判重练习](../connectors/iceberg/order-updates.md#哪些重复会触发错误)检查按目标行选分支的行为。两条来源都命中订单 1 且满足更新条件时拒绝，只有第一条满足时更新成 first。条件为 FALSE 和 NULL 时也可能判重失败。两条订单 2 均未匹配时反而都能插入。此处是目标端用例，源端也应以实际条件和重复行集对照，不能从“执行成功”推断业务键唯一。

## 多条语句的中途失败

Trino 的 [START TRANSACTION](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/sql/start-transaction.md) 需要具体 Connector 支持。目标不提供用 `START TRANSACTION`、`COMMIT`、`ROLLBACK` 包裹多句写入的能力。`INSERT OVERWRITE` 也不可用。

1. 先明确一次提交能表达哪些修改。确实只需一次 MERGE 时，仍要验证[写入后的下游窗口](lake.md#写入后还能续读吗)。
2. 允许分步时，逐句记下开始快照、目标身份、批号、返回信息和读回结果。先清空再 INSERT，第二句失败会留下空表。先删再补，也可能只完成了删除。
3. 未知结果先[查原请求和发布证据](../connectors/iceberg/lake-publication.md#不确定提交)。已确认写入但未记进度时只恢复进度。无法归因时停重试、停清理，保留原表与副本，禁止用另一条破坏性语句试探。
