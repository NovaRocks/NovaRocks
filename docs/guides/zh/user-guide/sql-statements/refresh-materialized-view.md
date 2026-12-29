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

按当前定义和源数据更新已物化的结果。刷新可能写入文件和发布快照。只写本次指定的对象。上游过期时按定义计算，无须先刷新上游。相同表可在各处读取不同分支或时间点，见[选择不同输入](../connectors/iceberg/materialized-views.md#对同一张表选择不同输入)。

刷新者的行过滤和列掩码会影响写入结果。换用户或修改规则不会自动替换已发布的数据，详见[策略与全量恢复](../connectors/iceberg/materialized-views.md#策略如何影响刷新结果)。 参见[行过滤与列掩码](../security/access.md#行过滤与列掩码)。

## 语法

```text
REFRESH MATERIALIZED VIEW view_name
```

执行者需要目标物化视图的 `UPDATE`。从执行者及其提交时的组开始，[逐层检查定义的读取权限](../security/access.md#刷新经过多层视图时)。例如定义直接汇总订单表时，执行者还要能读取涉及的订单列。即使本次无需写入，也要通过这些检查。

先看 SHOW CREATE、每次基表引用选中的快照和上次刷新信息。需要预先评估代价时使用 EXPLAIN REFRESH MATERIALIZED VIEW。全量、增量和无变化的选择受定义、历史可用性和实际实现限制。返回值不能直接当作新增的源行数。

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

首次合计 300。源和定义不变时第二次刷新返回 0。追加后，省略宽限的点名读取仍看到 300。本例再次刷新后看到 600。要确认存储已前进，应核对[实际发布](../connectors/iceberg/materialized-views.md)，不能只看两次 SUM 相同。

## 关闭增量后为什么仍返回 0

没有新的输入时，设置 `SET SESSION lake.incremental_refresh_enabled = false` 也可能得到 `MV refresh: NoChange`。核对 `EXPLAIN REFRESH` 和[最近一次发布](../connectors/iceberg/mv-practice.md#对照发布和查询结果)。需要计算时关闭增量才会改用全量策略。用完执行 `RESET SESSION lake.incremental_refresh_enabled`。只改过权限或过滤条件时，原来的结果可能仍然可读，先按[策略变化后的核对方法](../connectors/iceberg/materialized-views.md#策略如何影响刷新结果)检查授权范围。

## 常见错误

| 错误码 | 检查项 |
|---|---|
| `PERMISSION_DENIED` | 检查执行者对目标的 `UPDATE` 和对所引用对象的读取权。消息含 `View owner` 时，核对该层所有者的组和受托权限 |
| `NOT_SUPPORTED` | 消息含 `does not have an owner` 时，先[转让所有者](alter-materialized-view.md#转让所有者)，或用 `CREATE OR REPLACE` 重新创建 |

`EXPLAIN REFRESH MATERIALIZED VIEW` 做同样的检查。替换定义后若需要重建存储，重建前后都要检查。重建后权限收紧或规则来源不可用时，刷新会失败，存储可能已清空。恢复授权或服务后重新刷新。

## 相关操作

[ALTER MATERIALIZED VIEW](alter-materialized-view.md) · [运维核查](../administration/mv-management-continuation.md)

[同一笔订单的四次检查](../connectors/iceberg/materialized-views.md#一笔订单何时进入报表)对比点名、普通视图、原 SQL 和改写计划。
