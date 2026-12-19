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

# 窗口函数

[函数与运算符](README.md) · [聚合函数](aggregate.md)

## 在明细旁显示地区总额

[分组查询](../sql-statements/select.md)会把两笔 Asia 交易合成一行。要在每笔交易旁边显示同一个地区总额，可以把 `sum` 写成窗口函数。

```sql
WITH sales(id, region, amount) AS (
    VALUES (1, 'Asia', 100), (2, 'Europe', 200), (3, 'Asia', 300)
)
SELECT id, region, amount,
       sum(amount) OVER (PARTITION BY region) AS region_total
FROM sales
ORDER BY id;
```

| id | region | amount | region_total |
|---:|---|---:|---:|
| 1 | Asia | 100 | 400 |
| 2 | Europe | 200 | 200 |
| 3 | Asia | 300 | 400 |

`PARTITION BY region` 让每行只与同地区的行一起计算。这里没有指定窗口内排序，`sum` 对整个地区求和。两行 Asia 都显示 400，不要再把 `region_total` 这一列相加来计算全局总额。

## 按交易顺序累计金额

```sql
SELECT id, amount,
       row_number() OVER (ORDER BY id) AS pos,
       lag(amount) OVER (ORDER BY id) AS prev,
       sum(amount) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running
FROM (VALUES (1, 10), (2, 20), (3, 5)) AS t(id, amount)
ORDER BY id;
```

| id | amount | pos | prev | running |
|---|---|---|---|---|
| 1 | 10 | 1 | NULL | 10 |
| 2 | 20 | 2 | 10 | 30 |
| 3 | 5 | 3 | 20 | 35 |

`row_number` 从 1 开始编号。`lag` 取上一笔金额，首行没有上一笔。这里将 `sum` 用作窗口聚合，窗口从首行延伸到当前行，因此第 2 行的累计值为 30，仍保留单笔金额 20。

窗口里的排序决定哪一笔在前，最后的 `ORDER BY` 决定输出顺序。如果业务时间会重复，请增加能区分交易的排序列。按客户独立累计时，在每个 `OVER` 中用 `PARTITION BY` 指定客户列，再写排序和窗口范围。

## 并列时怎样排名

给入门数据增加一笔编号 4 的交易，金额与编号 3 同为 300。比较三种编号方式。

```sql
WITH sales(id, region, amount) AS (
    VALUES (1, 'Asia', 100), (2, 'Europe', 200),
           (3, 'Asia', 300), (4, 'Asia', 300)
)
SELECT region, id, amount,
       row_number() OVER (PARTITION BY region ORDER BY amount DESC, id) AS pos,
       rank() OVER (PARTITION BY region ORDER BY amount DESC) AS rnk,
       dense_rank() OVER (PARTITION BY region ORDER BY amount DESC) AS dense_pos
FROM sales
ORDER BY region, amount DESC, id;
```

| region | id | amount | pos | rnk | dense_pos |
|---|---:|---:|---:|---:|---:|
| Asia | 3 | 300 | 1 | 1 | 1 |
| Asia | 4 | 300 | 2 | 1 | 1 |
| Asia | 1 | 100 | 3 | 3 | 2 |
| Europe | 2 | 200 | 1 | 1 | 1 |

- `row_number()` 逐行编号。按金额降序再按唯一的 `id` 升序，编号 3 的交易排在编号 4 前面。
- `rank()` 只按金额排序。两笔 300 并列第一，下一笔排第三。
- `dense_rank()` 同样保留并列，下一笔排第二。要找金额最高的两种取值，用这个排名筛选。

如果给后两个窗口也追加唯一的 `id` 排序，两笔 300 就不会并列。最外层的 `ORDER BY` 可以稳定展示顺序，不会改变已经算出的名次。

## 每个地区只取一笔

在内层计算序号，再在外层筛选。直接在整个查询末尾写 `LIMIT 1` 只会返回一行。

```sql
WITH sales(id, region, amount) AS (
    VALUES (1, 'Asia', 100), (2, 'Europe', 200),
           (3, 'Asia', 300), (4, 'Asia', 300)
),
ranked AS (
    SELECT region, id, amount,
           row_number() OVER (PARTITION BY region ORDER BY amount DESC, id) AS pos
    FROM sales
)
SELECT region, id, amount
FROM ranked
WHERE pos = 1
ORDER BY region, id;
```

| region | id | amount |
|---|---:|---:|
| Asia | 3 | 300 |
| Europe | 2 | 200 |

将 `pos = 1` 改成 `pos <= 2`，每个地区最多返回两行。如果要保留所有并列第一的交易，把序号表达式换成 `rank() OVER (PARTITION BY region ORDER BY amount DESC) AS pos`，保留 `pos = 1`。这样 Asia 的 3 和 4 都会入选。

## 窗口内的条件求和

当前版本在窗口函数上使用 [FILTER](aggregate.md#用-filter-单独筛选一项统计) 会返回 `NOT_SUPPORTED`。如果要保留每行，只让正数参与求和，可以让 `CASE` 对其他行返回 NULL。

```sql
SELECT id, amount,
       sum(CASE WHEN amount > 0 THEN amount END) OVER () AS positive_total
FROM (VALUES (1, 100), (2, -20)) AS t(id, amount)
ORDER BY id;
```

两行的 `positive_total` 都是 100。第二笔的金额仍显示为 -20。`OVER ()` 将所有输入行放在同一个窗口中。

继续阅读[窗口边界、相邻行与分布](window-frame.md)，比较当前行、整个分区与并列值。
