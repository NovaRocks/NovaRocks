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

# Iceberg 物化视图与增量刷新

NovaRocks 的受管物化视图以 Iceberg 表保存结果。本文说明当前支持的入口和边界；部署中 FE 与 BE 使用正常的原生角色，测试采用 1 FE + 3 BE。

## 使用前提

- 使用 Iceberg REST catalog。原生 Hadoop/Hive catalog 不提供受管 MV 写入能力，管理操作在外部副作用前拒绝。
- 基表是 Iceberg format v3，且准确所选快照带 row range。`write.row-lineage` 不参与判断；从 v2 升级但尚未进行 v3 提交的快照会被拒绝，报错包含所选快照与恢复办法：执行一次 v3 提交，例如 OPTIMIZE，再重试。
- MV 目标表只要求格式 v3；新建目标不注入 `write.row-lineage`。
- MV 目标与基表位于同一 Iceberg catalog。定义的关系、字段和目标布局必须能由当前 provider 事实准确绑定；无法证明的形状拒绝，不猜测旧字段 ID 或 snapshot。
- 首次刷新需要基表当前有可钉住的 snapshot。刚创建、从未产生 snapshot 的空基表当前使刷新走 `SkipEmpty`；有 snapshot 但可见行数为零的基表可以发布零行结果。

## 创建与刷新

```sql
USE ice_rest.analytics;

CREATE MATERIALIZED VIEW orders_projection AS
SELECT order_key, region, amount FROM ice_rest.analytics.orders;

REFRESH MATERIALIZED VIEW orders_projection;
SELECT order_key, region, amount FROM orders_projection ORDER BY order_key;
```

CREATE 建立目标及定义、解释和配置。首次成功 REFRESH 发布结果快照及其 P。健康发布的全部源端点未变时，REFRESH 返回零行更新计数。
若源端点已推进且内容净零，刷新发布新 P 记录该进度。通过同一会话的 `SET SESSION ice_rest.incremental_refresh_enabled = false` 可执行全量覆盖。

由外部按依赖顺序显式刷新。下游读取上游已有且可服务的发布。使用 `EXPLAIN REFRESH` 判断计划和恢复资格。
重启和升级参见[物化视图刷新、启动与升级](../deployment/mv-management-continuation.md)。

## 查询改写

查询改写只在候选 MV 的定义、输入与输出版本、列绑定和查询语义都能证明匹配时使用。可以在 session 中开启并用 `EXPLAIN` 检查是否命中：

``` sql
SET SESSION enable_materialized_view_rewrite = true;
EXPLAIN SELECT region, SUM(amount)
FROM ice_rest.analytics.orders
GROUP BY region;
```

命中时计划包含 `rewritten with mv: <name>`。没有充分证明时保留基表计划；开启开关不保证每条查询都命中。当前匹配范围以 [`mv-rewrite` 用例](../../../tests/sql/correctness/mv-rewrite/sql/) 为准。

## 日期时间函数语义切换与回退

日期时间函数升级可能改变结果而保留公开签名。例如，TRC-6D6 前的 `date_format(d, '%c')` 对 3 月返回 `03`，新语义返回 `3`。升级后的 FE 可以用新语义重绑原 SQL，同时在湖中读到旧语义发布。底表快照没变时，个别受影响 MV 仍可能被改写选中。

1. 暂停受影响对象的外部刷新与业务流量，记录定义、依赖、对象 UUID、源快照、P 和代表值。
2. 由支持旧格式的程序处置不能保留的对象。需要重建时按目标定义创建，等准确基表版本可用后刷新。
3. 比较目标直读与关闭改写后的基表行袋，核对实际发布和输入快照后再开放业务流量。

Iceberg 的行谱系、增量窗口和原发布的选择条件参见[湖上对象与条件发布](../../adr/ADR-0282-materialized-view-mutations-use-lake-evidence.md)。
