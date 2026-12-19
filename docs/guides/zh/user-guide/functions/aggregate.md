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

# 聚合函数

[函数与运算符](README.md) · [签名索引](index.md#c)

## 行数和非空值数

```sql
SELECT count(*), count(x) FROM (VALUES (1), (NULL)) AS t(x);
```

输入有两行。第一行的 `x` 是 1，第二行的 `x` 是 NULL。`count(*)` 数两行，`count(x)` 只数第一个值，结果为 `2, 1`。
要按地区分别统计，在选择列表中增加地区列，并用 `GROUP BY` 按地区分组。可在[第一张表](../getting-started/first-iceberg-table.md)上尝试。

## 没有可加的值

```sql
SELECT sum(x), count(x) FROM (VALUES (CAST(NULL AS integer))) AS t(x);
```

结果为 `NULL, 0`。本例只有一行，且值为 NULL。求和没有数值输入，非空值个数为零。业务明确把缺失金额记为零时，才使用 `coalesce(sum(x), 0)`。

## 补零会改变平均值

```sql
SELECT count(*) AS orders, count(amount) AS known,
       sum(amount) AS revenue, avg(amount) AS average,
       avg(coalesce(amount, 0)) AS zero_filled
FROM (VALUES (100), (NULL), (0)) AS sales(amount);
```

| orders | known | revenue | average | zero_filled |
|---:|---:|---:|---:|---:|
| 3 | 2 | 100 | 50.0 | 约 33.33 |

已知金额只有 100 和 0，所以 `avg(amount)` 的分母是 2。先用 `coalesce` 把缺失金额改成零，分母变为 3。若只希望整组没有有效金额时显示零，可以在聚合后使用 `coalesce(avg(amount), 0)`，这组订单仍得到 50。

## 用 FILTER 单独筛选一项统计

报表要同时展示全部销售额和大额订单的销售额。把“单笔至少 250”放在聚合函数后，就能让不同指标使用不同的输入行。

```sql
WITH sales(region, amount) AS (
    VALUES ('Asia', 100), ('Europe', 200), ('Asia', 300)
)
SELECT region, count(*) AS orders, sum(amount) AS revenue,
       count_if(amount >= 250) AS large_orders,
       sum(amount) FILTER (WHERE amount >= 250) AS large_revenue
FROM sales
GROUP BY region
ORDER BY region;
```

| region | orders | revenue | large_orders | large_revenue |
|---|---:|---:|---:|---:|
| Asia | 2 | 400 | 1 | 300 |
| Europe | 1 | 200 | 0 | NULL |

`count_if` 只计条件为真的行。Europe 的一笔 200 仍参与 `revenue` 的计算，但没有金额送到最后一个 `sum`，所以 `large_revenue` 为 NULL。若把条件移到 [WHERE](../sql-statements/select.md#where-筛选明细having-筛选分组)，Europe 整组就会消失，Asia 的总额也会变为 300。

需要保留每笔明细时，见[窗口内的条件求和](window.md#窗口内的条件求和)。

## DISTINCT 按哪个值去重

```sql
SELECT count(*) AS rows_seen, count(DISTINCT id) AS orders,
       sum(amount) AS total, sum(DISTINCT amount) AS distinct_total
FROM (VALUES (1, 100), (2, 100), (3, 300)) AS sales(id, amount);
```

结果依次是 3、3、500 和 400。订单号有三个不同的值，金额只有 100 和 300 两个不同的值。`sum(DISTINCT amount)` 会少算第二笔 100。如果出现[连接后一笔订单对应多行](../sql-statements/join.md#为什么总额从-600-变成了-1000)，先查连接键和匹配关系。

## 何时用近似去重

需要精确人数时用 `count(DISTINCT user_id)`。允许估算时可用 `approx_distinct(user_id)`，也可用 `approx_distinct(user_id, DOUBLE '0.01')` 指定标准误差。标准误差描述估计值的分布，单次结果可能超出这个比例。两种计数都忽略 NULL，空输入和全 NULL 输入都返回 0。

同一人可能出现在多个分组中。计算总人数时，请对全部输入重新去重。直接相加各组的计数会重复计算跨组出现的人。
