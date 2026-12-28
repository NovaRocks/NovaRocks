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

# 八月订单的查询用上物化视图了吗

[定义与存储要求](materialized-views.md) · [刷新](../../sql-statements/refresh-materialized-view.md) · [管理与恢复](../../administration/mv-management-continuation.md)

八月报表经常查 5 日至 20 日的订单。另一个报表把结束日期延到 9 月 1 日。能不能让两份报表直接查询订单表，由系统自动读取同一份八月结果？先核对两份报表该返回哪些行，再查各自的执行计划。

## 选一个能覆盖常用报表的范围

下面在专用的 Iceberg REST 目录 `ice_rest` 中操作。先[启用存储表能力](materialized-views.md#先启用存储表能力)。使用能建表、建视图、读写及刷新、查看两张系统表的测试账号。第一轮不加行过滤、列掩码或其他改写候选。用同一个新连接完成，确认示例 Schema 尚不存在。创建失败时停止，换一个未用的名字。

```sql
CREATE SCHEMA ice_rest.aug_training;
USE ice_rest.aug_training;
CREATE TABLE events (dt VARCHAR, region VARCHAR, amount BIGINT)
WITH (format_version = 3);

INSERT INTO events
SELECT CASE n % 100
         WHEN 0 THEN '2021-07-25'
         WHEN 1 THEN '2021-08-05'
         WHEN 2 THEN '2021-08-15'
         WHEN 3 THEN '2021-08-25'
         ELSE '2021-09-01'
       END,
       CASE WHEN n % 200 < 100 THEN 'east' ELSE 'west' END,
       CAST(n % 100 AS BIGINT)
FROM TABLE(sequence(1, 24000)) t(n);

SET SESSION novarocks_enable_materialized_view_rewrite = false;
SELECT dt, count(*) AS orders, sum(amount) AS total
FROM events GROUP BY dt ORDER BY dt;
```

日期字符串统一用四位年、两位月和两位日。24,000 行中，7 月 25 日有 240 行，8 月 5 日、15 日、25 日各有 240 行，9 月 1 日有 23,040 行。八月三天金额依次是 240、480、720。按月保存这 720 行，保留两个报表需要的日期、金额，以及按地区筛选的能力。

```sql
CREATE MATERIALIZED VIEW aug_mv AS
SELECT dt, region, amount FROM events
WHERE dt >= '2021-08-01' AND dt < '2021-09-01';
SHOW CREATE MATERIALIZED VIEW aug_mv;
```

## 对照发布和查询结果

刚建好、刷新后、追加后、再次刷新后都做以下检查。每次记下主分支快照、发布时刻和行数、新鲜度、点名读取的结果。保留每条报表 SQL 的查询 ID 和计划。

```sql
SELECT snapshot_id FROM "events$refs" WHERE name = 'main';
SELECT name, freshness, last_fresh_time
FROM system.metadata.materialized_views
WHERE catalog_name = 'ice_rest' AND schema_name = 'aug_training' AND name = 'aug_mv';
SELECT name, last_refresh_time, last_refresh_rows, data_eligibility, manageability
FROM system.runtime.materialized_view_states
WHERE catalog_name = 'ice_rest' AND schema_name = 'aug_training' AND name = 'aug_mv';

SELECT count(*) AS orders, sum(amount) AS total FROM aug_mv;
SELECT dt, count(*) AS orders, sum(amount) AS total
FROM events WHERE dt BETWEEN '2021-08-05' AND '2021-09-01'
GROUP BY dt ORDER BY dt;
```

对以下两条查询分别查计划。去掉 `EXPLAIN` 可直接读明细，与上面的逐日汇总核对。汇总语句有额外的分组操作，它的计划不能代表这两条明细查询。

```sql
EXPLAIN SELECT dt, amount FROM events
WHERE dt BETWEEN '2021-08-05' AND '2021-08-20';
EXPLAIN SELECT dt, amount FROM events
WHERE dt BETWEEN '2021-08-05' AND '2021-09-01';
```

## 首次刷新并比较两份计划

刚建好尚无发布，点名查 `aug_mv` 可按默认 `INLINE` 执行定义，已经能得到 720 行、合计 1,440。执行首次刷新，再重复上面的检查。此时仍关闭透明改写，两条计划都应读基表。

```sql
EXPLAIN REFRESH MATERIALIZED VIEW aug_mv;
REFRESH MATERIALIZED VIEW aug_mv;
```

确认有了发布时间，`last_refresh_rows` 为 720，状态为 `MANAGEABLE`、`SERVABLE`，来源未变时新鲜度为 `FRESH`。再打开改写，重做两条 EXPLAIN 和结果检查。

```sql
SET SESSION novarocks_enable_materialized_view_rewrite = true;
```

| 查询截止日 | 应有的明细 | 这组数据开关打开后的计划 |
|---|---|---|
| 8 月 20 日 | 8 月 5 日和 15 日共 480 行，金额 720 | 可从八月结果再筛选。查找 `rewritten with mv: aug_mv`，核对扫描目标和剩余日期条件 |
| 9 月 1 日 | 八月 720 行，另有 9 月 1 日的 23,040 行，共 23,760 行 | `BETWEEN` 含上界，定义排除这一天。应读基表，没有该标记 |

开关前后两份报表各自的明细都应一致。若第二份报表确实要含 9 月 1 日，不能为命中视图把上界改成排除当天。若第一份没有命中，先保留两份计划，再按下文排查。

## 不写新订单，再关掉增量刷新

```sql
SET SESSION ice_rest.incremental_refresh_enabled = false;
EXPLAIN REFRESH MATERIALIZED VIEW aug_mv;
REFRESH MATERIALIZED VIEW aug_mv;
RESET SESSION ice_rest.incremental_refresh_enabled;
```

输入未变时，检查计划中的 `MV refresh: NoChange`、刷新返回的 0 和仍未推进的发布记录。关闭增量只影响确实需要计算时选择的刷新方式。单看返回 0 无法判断一次刷新是否发布了新结果。

## 追加一笔迟到的订单

```sql
INSERT INTO events VALUES ('2021-08-15', 'east', 7);
```

先不刷新，重做[同一组检查](#对照发布和查询结果)。主分支快照已变，旧发布仍是 720 行，`freshness` 应变为 `STALE`。默认宽限为零，点名读取会展开定义，8 月合计已经是 1,447。两条基表查询均不应再读旧发布。

```sql
EXPLAIN REFRESH MATERIALIZED VIEW aug_mv;
REFRESH MATERIALIZED VIEW aug_mv;
```

再次检查发布时间和新鲜度。8 月 15 日现在有 241 行，金额 487。点名读取应有 721 行。两份报表分别有 481 行和 23,761 行。以查询实际读到的行核对总数，别把一次刷新返回的计数直接当成视图总行数。分别重查两份计划，第一份又有机会命中，第二份仍超出范围。要衡量收益，请在相近负载下比较同一条查询的实际扫描量和耗时。

## 没有命中时按什么顺序检查

1. 核对连接上的开关、当前目录、SHOW CREATE、所需列和过滤边界。先用上面的第一条原始查询对照，再逐项加回报表的连接、表达式、分组和排序。参见[定义和改写条件](materialized-views.md#判断查询能否用作定义)。
2. 核对[读取和刷新身份](../../security/access.md#物化视图的所有者和刷新权限)。执行刷新的人可能只看到部分订单，受策略影响的发布不能用于透明改写。换账号后应重新比较明细和权限。
3. 对照源快照、发布记录和[宽限策略](materialized-views.md#点名读取与查询改写)。正宽限内的旧结果可能仍可用。来源被替换、列变动、历史断开或依赖不可确认时，先核查定义和[快照保留](materialized-views.md#刷新后的快照保留)。
4. 重启后检查[候选是否已恢复](../../administration/mv-management-continuation.md#改写候选何时恢复)。刷新超时或提交结果未知时先查原查询与发布状态，确认前暂缓重试和删除。

确认实验结束且发布结果明确后，只清理这次新建的对象。不要手工清理私有存储表。

```sql
RESET SESSION novarocks_enable_materialized_view_rewrite;
DROP MATERIALIZED VIEW ice_rest.aug_training.aug_mv;
DROP TABLE ice_rest.aug_training.events;
DROP SCHEMA ice_rest.aug_training;
```
