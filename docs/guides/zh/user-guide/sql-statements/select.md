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

# SELECT 查询

[语句索引](README.md) · [类型和 NULL](../sql-language/README.md) · [连接两张表](join.md)

同样是查询 Asia 的销售额，为什么有时得到 400，有时只有 300？用[第一次运行](../getting-started/README.md#4-执行查询)里的三笔销售记录比较下面的查询。每段 SQL 都能单独执行，无需建表。

## 先看输入行

```sql
SELECT id, region, amount
FROM (VALUES (1, 'Asia', 100), (2, 'Europe', 200), (3, 'Asia', 300))
     AS sales(id, region, amount)
ORDER BY id;
```

| id | region | amount |
|---:|---|---:|
| 1 | Asia | 100 |
| 2 | Europe | 200 |
| 3 | Asia | 300 |

`VALUES` 提供三行数据。`AS sales(id, region, amount)` 给这份输入和它的三列命名，列名按位置对应。`SELECT` 决定输出哪些列，也可以计算新值并用 `AS` 命名。

## WHERE 筛选明细，HAVING 筛选分组

目标是找出销售总额超过 250 的地区。先用 `WITH` 给输入起名，再按地区汇总。

```sql
WITH sales(region, amount) AS (
    VALUES ('Asia', 100), ('Europe', 200), ('Asia', 300)
)
SELECT region, count(*) AS orders, sum(amount) AS revenue
FROM sales
GROUP BY region
HAVING sum(amount) > 250
ORDER BY revenue DESC, region;
```

| region | orders | revenue |
|---|---:|---:|
| Asia | 2 | 400 |

Asia 的两笔都参与了求和。Europe 只有一笔 200，分组后被 `HAVING` 排除。`WITH` 定义的名字只在本条语句中有效。

分组后每个地区只输出一行。可以直接输出分组列 `region`，金额则需要说明如何合并。用 `sum(amount)` 取总额，用 `max(amount)` 取最大单笔金额。要保留每笔交易并在旁边显示地区总额，可以改用[窗口函数](../functions/window.md)。

如果只统计单笔金额至少为 200 的交易，再判断地区总额是否超过 250，就在分组前加 `WHERE`。

```sql
WITH sales(region, amount) AS (
    VALUES ('Asia', 100), ('Europe', 200), ('Asia', 300)
)
SELECT region, count(*) AS orders, sum(amount) AS revenue
FROM sales
WHERE amount >= 200
GROUP BY region
HAVING sum(amount) > 250
ORDER BY revenue DESC, region;
```

| 步骤 | Asia | Europe |
|---|---|---|
| 输入 | 100、300 | 200 |
| `WHERE amount >= 200` | 300 | 200 |
| `GROUP BY region` | 1 笔，合计 300 | 1 笔，合计 200 |
| `HAVING sum(amount) > 250` | 1 笔，合计 300 | 排除 |

可以临时删掉 `HAVING` 查看每组的笔数和金额，再逐步加回条件。只想筛选其中一个指标时，可以给它加上 [FILTER](../functions/aggregate.md#用-filter-单独筛选一项统计)。金额里有 NULL 时，先核对[行数和非空值数](../functions/aggregate.md#行数和非空值数)。

## 排序后取前几行

```sql
SELECT id, region, amount
FROM (VALUES (1, 'Asia', 100), (2, 'Europe', 200), (3, 'Asia', 300))
     AS sales(id, region, amount)
ORDER BY amount DESC, id ASC
LIMIT 2;
```

| id | region | amount |
|---:|---|---:|
| 3 | Asia | 300 |
| 2 | Europe | 200 |

`DESC` 从大到小排列金额。金额相同时，`id ASC` 让编号较小的交易在前。只写 `LIMIT 2` 不能保证选中金额最大的两笔。要在**每个地区**分别取前几笔，请用[窗口函数分组排名](../functions/window.md#每个地区只取一笔)。

排序列允许空值时显式写 `NULLS FIRST` 或 `NULLS LAST`。当前升序默认的空值位置与 Trino 484 有差异，见[三行复现](../migration/README.md#先复现一个结果差异)。

## 去重与合并

只需要地区清单时，对输出列使用 `DISTINCT`。

```sql
SELECT DISTINCT region
FROM (VALUES ('Asia', 100), ('Europe', 200), ('Asia', 300)) AS sales(region, amount)
ORDER BY region;
```

依次得到 Asia 和 Europe。将 `amount` 一起放进选择列表后，两笔 Asia 的金额不同，会保留三行。

合并两批数据时，先判断重复的行是否代表两笔真实交易。

```sql
WITH batches AS (
    SELECT 'Asia' AS region, 100 AS amount
    UNION ALL
    SELECT 'Asia', 100
)
SELECT count(*) AS orders, sum(amount) AS revenue
FROM batches;
```

`UNION ALL` 保留两行，结果是 2 笔、合计 200。改成 `UNION` 后，两个输出列完全相同的行只保留一份，结果是 1 笔、合计 100。按地区和金额去重会误删同额交易。若要识别重复订单，应保留能标识交易的订单号。

## 接着查

- 用一份[月度销售报表](monthly-sales.md)练习筛选、分组和计算达成率。
- 连接后金额变大，或没有交易的地区消失了，见 [JOIN 与匹配行数](join.md)。
- 已经建好 Iceberg 表时，可以把 `FROM` 后的示例输入换成真实表名。用[时间旅行](../connectors/iceberg/time-travel.md)对照不同快照，或用[执行计划](../performance/README.md)核对实际行数。
