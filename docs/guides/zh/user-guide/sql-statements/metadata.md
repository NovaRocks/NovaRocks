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

# 查找对象与管理会话

[按系统表查全部字段](system-tables.md) · [按语句查返回列和会话效果](README.md#发现对象与检查定义)

[语句索引](README.md) · [客户端](../clients/README.md) · [会话属性](../configuration/session.md) · [查询管理](../administration/queries.md)

## 从已知的系统表开始

```sql
SHOW CATALOGS;
SHOW SCHEMAS FROM system;
SHOW TABLES FROM system.runtime LIKE 'n%';
DESCRIBE system.runtime.nodes;
SELECT node_id, coordinator, state FROM system.runtime.nodes ORDER BY node_id;
```

依次确认目录、命名空间、表、列定义和可见节点。`SHOW CATALOGS` 应含 `system`，其他目录随部署变化。第三条找到 `nodes`。`DESCRIBE` 与 `SHOW COLUMNS FROM` 可用于看列名和类型。`TABLE system.runtime.nodes` 能直接取整张表。查看各 BE 是否具备预期 Catalog 的执行资格，还要核对[成员与就绪状态](../administration/cluster.md)。

```sql
SELECT table_name
FROM system.information_schema.tables
WHERE table_schema = 'runtime'
ORDER BY table_name;
```

能看到 `materialized_view_states`、`materialized_view_storage_orphans`、`nodes` 和 `queries`。需要过滤、关联或排序时，用 `catalog.information_schema` 下的视图。其他目录也使用各自的 `information_schema`。`system.metadata.materialized_views` 提供物化视图信息，`system.jdbc` 供客户端获取 JDBC 元数据。

用 [SHOW CREATE SCHEMA](show-create-schema.md) 查看指定目录中的库定义。[SHOW CREATE TABLE](show-create-table.md) 在表转发后显示实际目标的定义。

系统表只读。对 `system.runtime.nodes` 发 `SHOW CREATE TABLE` 会返回 `NOT_SUPPORTED`。查看外部表时，若列清单缺少某张 Iceberg 表，先用 `SHOW COLUMNS FROM lake.demo_shop.sales` 直接查目标表，还可取 `SHOW CREATE TABLE`。列清单遇到单张基表加载或列解释失败时可能跳过整张表，不能据此认定已删除。

## 查会话、函数和当前名字

```sql
SHOW SESSION LIKE 'enable_dynamic_filtering';
SHOW FUNCTIONS LIKE 'count';
```

`SHOW SESSION` 的 Value 是本次值，Default 是默认值。用[会话示例](README.md#会话与预编译)比较修改、查询与恢复。`SHOW FUNCTIONS` 的两条 count 按实参区分，详见[签名索引](../functions/index.md#c)。

下面三条在同一个 CLI 会话中执行。为免改变日常默认目录，建议另开一个 CLI 进程。

```sql
USE system.runtime;
SELECT current_catalog, current_schema, current_user;
SHOW TABLES LIKE 'n%';
```

前两列返回 system、runtime，第三列是当前用户。最后一条可以省略 `FROM system.runtime`，结果包含 nodes。关闭该 CLI 后重新连接，可以用全名继续查询。使用 HTTP 时客户端需保存服务端返回的目录、Schema、会话属性和预编译语句。

## 识别执行边界

| 操作 | 当前结果与下一步 |
|---|---|
| `START TRANSACTION`、`COMMIT`、`ROLLBACK` | 启动事务返回 `NOT_SUPPORTED`。无事务时后两条返回 `NOT_IN_TRANSACTION`。逐条核对写入是否已生效 |
| [SET SESSION AUTHORIZATION](set-session.md#切换后续语句的用户)、[RESET SESSION AUTHORIZATION](reset-session.md#恢复连接身份) | 客户端须支持会话授权，代理须获准 |
| `SET PATH` | 不支持。核对连接身份、默认 Catalog 和 Schema |
| `CREATE ROLE`、`DROP ROLE`、`SET ROLE`、`GRANT`、`REVOKE`、`DENY`、`SHOW GRANTS`、`SHOW ROLES`、`SHOW ROLE GRANTS` | 不提供这些 SQL 授权操作。先读[访问边界](../security/README.md) |
| `ALTER … SET AUTHORIZATION` | [普通视图](alter-view.md)和[物化视图](alter-materialized-view.md#转让所有者)可以转给用户。对 TABLE、SCHEMA 返回 `NOT_SUPPORTED`，例如 `ALTER TABLE lake.demo_shop.sales SET AUTHORIZATION USER analyst` 不能转交表所有权。迁移前核实外部目录所用身份和[权限边界](../security/access.md) |
| `CREATE FUNCTION`、`DROP FUNCTION`、`SHOW CREATE FUNCTION` | 不支持。用 SHOW FUNCTIONS 核对已安装的重载 |
| `ALTER SCHEMA … RENAME TO` | 不支持。分别列出源、目标下的对象并确认依赖后再安排迁移 |

解析失败先查拼写和引号。语法能解析但返回 `NOT_SUPPORTED` 时，检查对象种类、选项和 Connector 支持范围。`TABLE_NOT_FOUND` 与 `COLUMN_NOT_FOUND` 则先复核名称、别名和当前上下文。
