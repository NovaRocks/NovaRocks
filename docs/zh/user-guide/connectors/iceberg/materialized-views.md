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

[Iceberg 操作与版本](README.md) · [用户手册](../../README.md)

NovaRocks 的受管物化视图以 Iceberg 表保存结果。本文说明当前支持的入口和边界；部署中 FE 与 BE 使用各自的部署角色，测试采用 1 FE + 3 BE。

## 使用前提

- 使用 Iceberg REST catalog。Hive Metastore 为只读入口，管理操作在外部副作用前拒绝。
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

CREATE 建立公开定义和私有存储。REFRESH 在同一结果提交保存数据、标准 `refresh-state` 与私有发布记录。定义版本和源端点均未变化时，普通 REFRESH 返回 0 且不提交。源端点推进但结果净零时，REFRESH 仍发布新水位。

成功的 REFRESH 返回一行 `rows BIGINT` 和相同的 `updateCount`。全量刷新返回写入行数，增量按实际插入和删除计数。分区替换按旧切片实际可见的移除行数加新切片写入行数计。这与发布后结果表的总行数分别记录。会话设置 `ice_rest.incremental_refresh_enabled = false` 可要求全量覆盖。
由外部按依赖顺序显式刷新。下游读取上游已有且可服务的发布。使用 `EXPLAIN REFRESH` 判断计划和恢复资格。
重启和升级参见[物化视图刷新、启动与升级](../../../../guides/deployment/mv-management-continuation.md)。

## 点名读取与查询改写

默认宽限为零，过时行为为 `INLINE`。可以在定义中显式设定：

```sql
CREATE MATERIALIZED VIEW orders_with_grace
GRACE PERIOD INTERVAL '5' MINUTE
WHEN STALE FAIL
AS SELECT order_key, amount FROM ice_rest.analytics.orders;
```

语句按自己的开始时刻比较宽限，时间起点为适用发布的刷新开始时刻。超过宽限后，`INLINE` 展开当前定义，`FAIL` 返回 `VIEW_IS_STALE`。版本不符也适用点名读取的宽限，但透明改写只使用版本相符的候选。`SHOW CREATE MATERIALIZED VIEW` 显示有效策略。替换定义时，省略的策略项恢复各自的默认值；改列注释保留策略。

查询改写只在候选 MV 的定义、输入与输出版本、列绑定和查询语义都能证明匹配时使用。可以在 session 中开启并用 `EXPLAIN` 检查是否命中：

```sql
SET SESSION enable_materialized_view_rewrite = true;
EXPLAIN SELECT region, SUM(amount)
FROM ice_rest.analytics.orders
GROUP BY region;
```

命中时计划包含 `rewritten with mv: <name>`。没有充分证明时保留基表计划；开启开关不保证每条查询都命中。当前匹配范围以 [`mv-rewrite` 用例](../../../../../tests/sql/correctness/mv-rewrite/sql) 为准。

## 互通与升级

NovaRocks 在结果表快照上发布标准 `refresh-state`，在公开 View 上写入显式宽限与过时策略。实现相同记录约定的外部读者可使用这些事实读取 NovaRocks 的发布。NovaRocks 读取外来 MV 的查询入口由后续版本提供。创建、刷新、修改和删除 NovaRocks MV 均通过 NovaRocks 执行。

新版采用新的私有文档格式。升级前暂停旧版 MV 的创建、刷新与修改，等在途语句退出，再用旧版本删除此前创建的全部 MV。清理经核实的旧私有表后部署新版，按保存的定义重建和刷新。[部署顺序](../../../../guides/deployment/mv-management-continuation.md#旧对象与名字重用)

## 日期时间函数语义切换与回退

日期时间函数升级可能改变结果而保留公开签名。例如，TRC-6D6 前的 `date_format(d, '%c')` 对 3 月返回 `03`，新语义返回 `3`。升级后的 FE 可以用新语义重绑原 SQL，同时在湖中读到旧语义发布。底表快照没变时，个别受影响 MV 仍可能被改写选中。

1. 暂停受影响对象的外部刷新与业务流量，记录定义、依赖、对象 UUID、源快照、P 和代表值。
2. 由支持旧格式的程序处置不能保留的对象。需要重建时按目标定义创建，等准确基表版本可用后刷新。
3. 比较目标直读与关闭改写后的基表行袋，核对实际发布和输入快照后再开放业务流量。

Iceberg 的行谱系、增量窗口和原发布的选择条件参见[湖上对象与条件发布](../../../../adr/ADR-0282-materialized-view-mutations-use-lake-evidence.md)。
