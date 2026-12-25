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

# REFRESH MATERIALIZED VIEW

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

按当前定义和源数据更新已物化的结果。刷新可能写入文件和发布快照。

## 语法

```text
REFRESH MATERIALIZED VIEW view_name
```

执行者需要物化视图的刷新权，文件规则用 `UPDATE` 表示。基表按物化视图所有者当前的用户和组检查，执行者自己不需要基表权限。

先看 SHOW CREATE、基表当前快照和上次刷新信息。需要预先评估代价时使用 EXPLAIN REFRESH MATERIALIZED VIEW。全量、增量和无变化的选择受定义、历史可用性和实际实现限制。返回值不能直接当作新增的源行数。

## 示例

沿用 [CREATE MATERIALIZED VIEW](create-materialized-view.md) 的连接和对象，尚未刷新且基表只有两行。

```sql
REFRESH MATERIALIZED VIEW lake.demo_shop.mv_sales;
SELECT sum(amount) FROM lake.demo_shop.mv_sales;
REFRESH MATERIALIZED VIEW lake.demo_shop.mv_sales;
INSERT INTO lake.demo_shop.sales VALUES (3,300);
SELECT sum(amount) FROM lake.demo_shop.mv_sales;
REFRESH MATERIALIZED VIEW lake.demo_shop.mv_sales;
SELECT sum(amount) FROM lake.demo_shop.mv_sales;
```

首次合计 300。源和定义不变时第二次刷新返回 0。追加后、再次刷新前就可能因 INLINE 看到 600。本例刷新后仍为 600。要确认存储已前进，应核对[实际发布](../connectors/iceberg/materialized-views.md)，不能只看两次 SUM 相同。

## 常见错误

| 错误码 | 检查项 |
|---|---|
| `PERMISSION_DENIED` | 消息含 `Materialized view owner` 时，核对所有者当前的组和基表权限。否则核对执行者的刷新权 |
| `NOT_SUPPORTED` | 消息含 `does not have an owner` 时，先[转让所有者](alter-materialized-view.md#转让所有者)，或用 `CREATE OR REPLACE` 重新创建 |

`EXPLAIN REFRESH MATERIALIZED VIEW` 做同样的检查。

## 相关操作

[ALTER MATERIALIZED VIEW](alter-materialized-view.md) · [运维核查](../administration/mv-management-continuation.md)

[同一笔订单的四次检查](../connectors/iceberg/materialized-views.md#一笔订单何时进入报表)对比点名、普通视图、原 SQL 和改写计划。
