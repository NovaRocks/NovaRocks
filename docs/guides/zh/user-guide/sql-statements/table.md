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

# TABLE

[语句索引](README.md) · [SELECT](select.md) · [子查询与集合运算](query-forms.md)

查询关系的全部列。`TABLE lake.shop.sales` 可用来查看整表，取列和筛选用 SELECT。这里的 TABLE 是查询的起点，和 CREATE TABLE 中的对象类型、表函数的调用语法各有用途。

```text
TABLE qualified_name
[ ORDER BY key [, ...] ] [ OFFSET n ROWS ] [ LIMIT n ]
```

## 不建表也能试

```sql
WITH sales(id,amount) AS (VALUES (1,100),(2,200),(3,300))
TABLE sales ORDER BY id;
WITH sales(id,amount) AS (VALUES (1,100),(2,200),(3,300))
(TABLE sales) ORDER BY id DESC LIMIT 2;
```

第一条返回 id 和 amount 两个 INTEGER 列，值为 (1,100)、(2,200)、(3,300)。第二条保留最后两笔，先 3 后 2。`TABLE t WHERE ...` 和 `TABLE t AS s` 不能直接这样书写，使用 `SELECT * FROM (TABLE t) AS s WHERE ...`。

## 用作集合和写入的来源

在有权写入的独占 Iceberg REST Schema 中执行。这里假设 `lake.demo_shop` 已存在且下面两个名字空闲。使用自己的名称，结束后只清理自己的表。

```sql
CREATE TABLE lake.demo_shop.sales (id INTEGER, amount INTEGER) WITH (format_version=3);
INSERT INTO lake.demo_shop.sales VALUES (1,100),(2,200),(3,300);
TABLE lake.demo_shop.sales ORDER BY id;
SELECT * FROM lake.demo_shop.sales ORDER BY id;
(TABLE lake.demo_shop.sales) ORDER BY id DESC LIMIT 2;
TABLE lake.demo_shop.sales UNION ALL VALUES (4,400) ORDER BY 1;
CREATE TABLE lake.demo_shop.sales_copy (id INTEGER, amount INTEGER) WITH (format_version=3);
INSERT INTO lake.demo_shop.sales_copy TABLE lake.demo_shop.sales;
SELECT * FROM lake.demo_shop.sales_copy ORDER BY id;
```

TABLE 和 SELECT * 在这里返回相同的列名、类型与三行数据。带括号的查询只取两行。UNION ALL 另加 (4,400)，不会把第四行写回原表。INSERT 按位置复制原表的三行。要选列、改顺序或加条件，应把来源写成 SELECT。

普通查询和物化视图定义的限制不同。在启用物化视图的 REST 环境中，`CREATE MATERIALIZED VIEW lake.demo_shop.mv_sales AS TABLE lake.demo_shop.sales` 当前会被拒绝，错误为 `GENERIC_INTERNAL_ERROR`，信息中含 `TABLE query bodies`。请改用满足[物化视图定义条件](../connectors/iceberg/materialized-views.md)的显式 SELECT。

```sql
DROP TABLE lake.demo_shop.sales_copy;
DROP TABLE lake.demo_shop.sales;
```
