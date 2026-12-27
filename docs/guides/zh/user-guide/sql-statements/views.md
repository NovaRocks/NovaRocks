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

# 选择普通视图、结果表或物化视图

[语句索引](README.md) · [物化视图](../connectors/iceberg/materialized-views.md) · [读写与建表](../connectors/iceberg/dml.md)

需要复用一段定义并查询当前基表时用普通视图。要保留某次计算的结果用 CTAS。需要管理已物化的数据、刷新和查询改写时用物化视图。

## 创建普通视图

使用支持视图和暂存建表的可写 Iceberg REST Catalog。先按[第一张表](../getting-started/first-iceberg-table.md)准备连接，在 `lake` 下新建独占 Schema，并把下文的 `demo_shop` 全部替换成这个名字。表和视图都要使用新名称。

```sql
CREATE TABLE lake.demo_shop.sales (region VARCHAR, amount INTEGER)
WITH (format_version = 3);
INSERT INTO lake.demo_shop.sales VALUES ('Asia', 100), ('Europe', 200);
CREATE VIEW lake.demo_shop.sales_by_region AS
SELECT region, sum(amount) AS revenue
FROM lake.demo_shop.sales GROUP BY region;
SHOW CREATE VIEW lake.demo_shop.sales_by_region;
SELECT * FROM lake.demo_shop.sales_by_region ORDER BY region;
```

先确认定义指向本次的表。查询结果为 Asia 100、Europe 200。给聚合结果明确命名，以便下游查询引用。上例省略了 `SECURITY`，查看定义时会看到 `SECURITY DEFINER`。如果要让直接查询的每个读者都按自己的权限访问 sales，请在 `AS` 前写 `SECURITY INVOKER`。普通视图没有 `REFRESH VIEW` 操作，语法和表函数参数的取值见 [CREATE VIEW](create-view.md)。

## 保留结果并改变输入

```sql
CREATE TABLE lake.demo_shop.sales_copy AS
SELECT region, amount FROM lake.demo_shop.sales;
INSERT INTO lake.demo_shop.sales VALUES ('Asia', 300);
SELECT * FROM lake.demo_shop.sales_by_region ORDER BY region;
SELECT region, sum(amount) AS revenue
FROM lake.demo_shop.sales_copy GROUP BY region ORDER BY region;
```

新写入使视图中的 Asia 变为 400，复制表中的 Asia 仍为 100，Europe 均为 200。CTAS 在创建时写了两行。需要继续跟随源表变化时要自行更新复制表，或选择有刷新操作的物化视图。

## 替换定义并清理

```sql
CREATE OR REPLACE VIEW lake.demo_shop.sales_by_region AS
SELECT region, sum(amount) AS revenue
FROM lake.demo_shop.sales WHERE amount >= 200 GROUP BY region;
SELECT * FROM lake.demo_shop.sales_by_region ORDER BY region;
```

替换后只统计单笔不少于 200 的交易，结果为 Asia 300、Europe 200。这次替换仍省略了 `SECURITY`，替换者成为所有者。替换共享视图之前先用 [SHOW CREATE VIEW](show-create-view.md) 核对模式和定义，核实下游使用的列名和类型。仅需更换所有者时用 [ALTER VIEW](alter-view.md)。普通视图不支持 `ALTER VIEW RENAME`。涉及时间列时另见[历史视图核查](../connectors/iceberg/temporal-view-upgrade.md)。

按依赖顺序删除本次示例对象。确认没有其他对象后按[语句索引](README.md#清理示例)删除本次新建的空 Schema。

```sql
DROP VIEW lake.demo_shop.sales_by_region;
DROP TABLE lake.demo_shop.sales_copy;
DROP TABLE lake.demo_shop.sales;
```
