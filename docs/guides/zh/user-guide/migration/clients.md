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

# 迁移 CLI、驱动和报表工具

[按原名查差异](compatibility.md) · [连接教程](../clients/README.md) · [身份与资源保护](governance.md) · [切流演练](../deployment/cutover.md)

报表能试连、能生成预览，却在导出第 2 页时报错，排查时需要保留工具真正发出的 SQL 和原查询 ID。先用同一账号直连 FE，再在报表工具中重做同一操作。一次只改变一种条件。下面以 [Trino 484 的客户端协议](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/client/client-protocol.md)为参照。

## 连接与取数

| 需要迁移的入口 | 在 NovaRocks 上先验证 | 何时停止切换 |
|---|---|---|
| [Trino CLI 484](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/client/cli.md) | [命令与分页](../clients/cli.md)。用户、来源、时区、Catalog 和 Schema 与脚本一致，确认退出码，按主键检查缺行与重复 | TSV 空字段可能混淆空串和 NULL。导入方需要区别时用能保留类型的读取方式 |
| [JDBC 484](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/client/jdbc.md) | [驱动属性](../clients/jdbc.md)、[绑定参数](../clients/http.md#选择命令行还是应用连接)。连接池按实际 `explicitPrepare` 分别检查 PREPARE / EXECUTE / DEALLOCATE 和 EXECUTE IMMEDIATE | 登录后仍可能在 HEAD 校验、元数据访问、初始化 SET 或预编译失败。先确认请求内容和权限，不能只换连接串 |
| Python DB-API | [0.340.0 示例](../clients/python.md)用两笔订单核对 Decimal、None、空批次、参数和取消。Python 包有独立版本号 | 第一个批次成功仍可能在后续页收到错误。依赖特定容器类型、事务或另一驱动版本时须单独验 |
| 自有 HTTP 客户端 | 核对[能力协商](../clients/http.md#协商类型和实际值)，用[分页样本](../clients/pages.md)检查空页、列类型、会话回写和终页错误 | 只读首个响应、忽略页内 error、转发认证头到未知目标，都会造成错误结论或风险 |
| 结果 spooling | Trino 484 支持让客户端从对象存储拉取分段结果。此处使用直接协议，沿 FE 返回的 `nextUri` 取页。设置 `spooling_enabled=true` 不能启用分段协议 | 工具必须下载分段、依赖分段地址续传或依赖原有带宽模型时没有等价替代。先验证直接模式、客户端内存和 FE 出口 |
| BI 平台和 SQL 编辑器 | 在实际版本中试连接、列举数据集、预览、带筛选参数运行、完整导出、取消、归还连接并换用户复用。核对工具自动添加的 SQL | 驱动可用不构成上层产品的支持承诺。元数据探测、登录方式或必须的语法不能满足时保留原入口 |

新连接先用 `SELECT 1`，再用同一角色查一张有权读取的表。对[多页样本](../clients/pages.md#三种客户端的核对样本)，按 id 从 1 到 8000 逐行比对，第二列应为 NULL，第三列长度 160。不要约定页数。接着在同一连接执行下列语句，工具需保留服务器的预编译响应头。

```sql
PREPARE add_one FROM SELECT CAST(? AS INTEGER) + 1;
EXECUTE add_one USING 41;
DEALLOCATE PREPARE add_one;
EXECUTE IMMEDIATE 'SELECT CAST(? AS INTEGER) + 1' USING 41;
```

两次执行均应得到 42。释放以后不应继续发送已删除的名字。还要检查驱动能否在连接池回收时清除 Catalog、会话与用户上下文。如果工具把多条写入放入一个事务，先核对[事务边界](writes.md)。

## 报表发现与计划解析

| Trino 484 使用方式 | 目标端的判断与下一步 |
|---|---|
| [EXPLAIN](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/sql/explain.md) 的 TYPE VALIDATE、TYPE IO、FORMAT JSON | [普通 EXPLAIN](../sql-statements/explain.md) 支持逻辑和分布式文本计划。TYPE VALIDATE 可校验查询和 Iceberg INSERT，成功返回一行布尔真值。TYPE IO 为查询和 Iceberg INSERT 返回一格 JSON。查询的 FORMAT JSON 返回一格分布式计划。TYPE LOGICAL 配合 JSON 时另有弃用警告。EXPLAIN ANALYZE 会执行查询 |
| [SHOW STATS](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/sql/show-stats.md) | [表目标](../sql-statements/show-stats.md)可用，`SHOW STATS FOR (SELECT …)` 不支持。表统计不能替代过滤、连接后的估算，精确行数用实际查询核实 |
| [system.runtime.tasks](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/connector/system.md#runtimetasks) | 目标没有可查询的同名任务表。按 [runtime.nodes、runtime.queries](../sql-statements/system-tables.md#运行和元数据)核对节点与语句，再按原 ID 查[查询详情](../administration/queries.md#查询详情与历史)。历史可能清退，任务明细可能裁剪。需要跨查询扫描完整任务明细的告警不能原样迁移 |
| 目录枚举、列探测 | 从[系统表](../sql-statements/system-tables.md)查 `system.jdbc.tables`、`system.jdbc.columns` 和各 Catalog 的 `information_schema.columns`。以实际用户按 Schema 和表名缩小范围，抽查通配符、列序、显示类型和可见性。空结果还要排除权限和元数据加载失败 |

### 核对跨 schema 的 INSERT

`INSERT INTO dst.report SELECT id FROM orders` 用当前会话的 catalog 和 schema 查找 `orders`。此前跨 schema 写入可能读取目标 schema 下的同名表。若两张表都存在且列类型兼容，请核对历史写入的主键与来源。修复只影响之后的语句，不会重写历史数据。可以显式限定源表来指定数据来源。

## 取消与断线

用只读查询各演练一次[运行中取消和完成后取消](../clients/http.md#同一个-204-两种终态)。前者应看到原查询的 USER_CANCELED 和工作退出。若完成在先，后到的 DELETE 即使返回 204 也可保留 FINISHED。还需检查工具究竟发送了取消请求、仅停止取数，还是在断线后自动重提。

只在已知重放条件下重取原页，不能把新的 POST 当作续页。写操作在驱动报错、断线或取消后仍要[核对提交](../connectors/iceberg/lake-publication.md#不确定提交)。没有归因证据时停止自动重试和相关清理。收尾时释放预编译、游标、连接和本次测试的临时凭据。
