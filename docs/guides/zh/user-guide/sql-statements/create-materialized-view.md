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

# CREATE MATERIALIZED VIEW

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

保存查询定义并建立私有存储，供后续刷新、读取和可用的自动改写使用。

## 语法

```text
CREATE [ OR REPLACE ] MATERIALIZED VIEW [ IF NOT EXISTS ] view_name
    [ GRACE PERIOD interval ] [ WHEN STALE { INLINE | FAIL } ]
    [ COMMENT 'text' ] [ WITH (property = value [, ...]) ] AS query
```

创建和 `OR REPLACE` 都从执行者开始检查定义中的对象。成功后，执行者成为所有者。以后每次刷新从发起该次刷新的用户开始检查，见[所有者和刷新权限](../security/access.md#物化视图的所有者和刷新权限)。

OR REPLACE 与 IF NOT EXISTS 互斥。前者请求更换已有定义，后者在同名物化视图存在时跳过创建。它们都不能把普通表就地转成物化视图。GRACE PERIOD 指定允许的宽限间隔。超过宽限期时，INLINE 允许使用源查询，FAIL 要求报告过期。先确定源表、投影列与分区方式是否满足[定义约束](../connectors/iceberg/materialized-views.md#判断查询能否用作定义)。显式列名便于以后定位类型变化。不要使用 [TABLE 查询体](table.md) 直接定义物化视图。定义成功后单独做首次刷新，再验证实际数据。

## 两个 WITH 放在哪里

`AS` 前的 `WITH (sorted_by=ARRAY['id'])` 可以指定存储属性。`AS` 后的查询不能用 `WITH x AS (...)` 定义 CTE，也不接受命名 `WINDOW`。`ORDER BY`、`LIMIT`、`OFFSET` 和 `FETCH` 可以使用，每次刷新重算整个结果。例如保存金额最高的十条订单时，用 `ORDER BY amount DESC, id LIMIT 10` 选出这十行，读取时再写一次 `ORDER BY` 决定次序。

## 示例

先按[物化视图配置](../connectors/iceberg/materialized-views.md)启用 REST 存储扩展，在同一连接执行 `USE lake.demo_shop`。HTTP 客户端同时提供默认 Catalog 和 Schema。下例沿用专用 sales 表的最初两行。

```sql
CREATE MATERIALIZED VIEW lake.demo_shop.mv_sales AS
SELECT id, amount FROM lake.demo_shop.sales;
SHOW CREATE MATERIALIZED VIEW lake.demo_shop.mv_sales;
```

检查结果中的查询、宽限期、过期行为和存储属性。省略 GRACE PERIOD 时，点名读取默认无限宽限。没有可用发布时，WHEN STALE INLINE 允许读时回到原查询。看到结果正确还不足以证明已刷新。即使基表写全三段名，省略默认上下文也可能报 `missing default catalog`。

## 相关操作

[REFRESH MATERIALIZED VIEW](refresh-materialized-view.md) · [SHOW 与诊断](metadata.md)
