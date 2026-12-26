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

## 窗口函数逐项查阅

每个输入行都得到一个结果。PARTITION BY 决定重新开始计算的位置。窗口内的排序定义相邻关系，外层 ORDER BY 控制最终展示。按相同排序键计算并列名次，要求稳定的行位置时加入唯一键。下例列出的是按行排列的结果。

### `row_number`

<!-- doc:function -->

`row_number() → bigint`

在分区中从 1 逐行编号。并列键也分配不同编号。

`SELECT row_number() OVER (ORDER BY i) FROM (VALUES 2,1) t(i) ORDER BY i` 得到 `[[1],[2]]`。

### `rank`

<!-- doc:function -->

`rank() → bigint`

按排序键排名，并列行同名次，下一名跳过已占用的位置。

`SELECT rank() OVER (ORDER BY x) FROM (VALUES 1,1,2) t(x) ORDER BY x` 得到 `[[1],[1],[3]]`。

### `dense_rank`

<!-- doc:function -->

`dense_rank() → bigint`

并列名次相同，下一组只增加 1。

`SELECT dense_rank() OVER (ORDER BY x) FROM (VALUES 1,1,2) t(x) ORDER BY x` 得到 `[[1],[1],[2]]`。

### `percent_rank`

<!-- doc:function -->

`percent_rank() → double`

用名次减一除以分区总行数减一，单行分区为 0。

`SELECT percent_rank() OVER (ORDER BY x) FROM (VALUES 1,2,3) t(x) ORDER BY x` 得到 `[[0],[0.5],[1]]`。

### `cume_dist`

<!-- doc:function -->

`cume_dist() → double`

排在当前行之前和与其并列的总行数除以分区大小。

`SELECT cume_dist() OVER (ORDER BY x) FROM (VALUES 1,2) t(x) ORDER BY x` 得到 `[[0.5],[1]]`。

### `ntile`

<!-- doc:function -->

`ntile(bigint) → bigint`

按正整数桶数尽量均分行，余数优先分到前面的桶。相同排序值可能被分到两桶。

`SELECT ntile(2) OVER (ORDER BY x) FROM (VALUES 1,2,3) t(x) ORDER BY x` 得到 `[[1],[1],[2]]`。

### `lag`

<!-- doc:function -->

`lag(T) → T`、`lag(T, bigint) → T`、`lag(T, bigint, D) → T`

向前找给定偏移量的行，默认为 1。分区外取第三项或 NULL，行存在但值为空时保留 NULL。如果值与默认值没有共同类型，例如整数列搭配 VARCHAR 默认值，调用会在分析时报 `FUNCTION_NOT_FOUND`。

`SELECT lag(x,1,0) OVER (ORDER BY x) FROM (VALUES 1,2) t(x) ORDER BY x` 得到 `[[0],[1]]`。

### `lead`

<!-- doc:function -->

`lead(T) → T`、`lead(T, bigint) → T`、`lead(T, bigint, D) → T`

向后找，参数与 [lag](#lag) 相同。偏移非负，不跨分区。

`SELECT lead(x,1,0) OVER (ORDER BY x) FROM (VALUES 1,2) t(x) ORDER BY x` 得到 `[[2],[0]]`。

### `first_value`

<!-- doc:function -->

`first_value(T) → T`

取当前帧内第一行的值，帧为空时为 NULL。

`SELECT first_value(x) OVER (ORDER BY x ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM (VALUES 1,2) t(x) ORDER BY x` 得到 `[[1],[1]]`。

### `last_value`

<!-- doc:function -->

`last_value(T) → T`

取当前帧的末行值。要始终读分区末行，显式写到 UNBOUNDED FOLLOWING。

`SELECT last_value(x) OVER (ORDER BY x ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM (VALUES 1,2) t(x) ORDER BY x` 得到 `[[2],[2]]`。

### `nth_value`

<!-- doc:function -->

`nth_value(T, bigint) → T`

从当前帧的开头数，取第 N 项。N 从 1 开始，可以随当前行变化。默认的 `RESPECT NULLS` 把空值也算作一项，`IGNORE NULLS` 只数非空值。空帧、N 为 NULL 或候选不足时返回 NULL。帧非空且 N 小于 1 时，查询报错。

```sql
SELECT i, n,
       nth_value(v, n) OVER w AS including_nulls,
       nth_value(v, n) IGNORE NULLS OVER w AS skipping_nulls
FROM (VALUES (1, NULL, 1), (2, 7, 1), (3, 9, 2)) t(i, v, n)
WINDOW w AS (ORDER BY i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
ORDER BY i;
```

| i | n | including_nulls | skipping_nulls |
|---:|---:|---:|---:|
| 1 | 1 | NULL | NULL |
| 2 | 1 | NULL | 7 |
| 3 | 2 | 7 | 9 |

最后一行的帧是 `[NULL, 7, 9]`。把 NULL 计入位置时，第 2 项是 7。跳过 NULL 时，第 2 项是 9。

### 同一组并列行的两种累计结果

```sql
SELECT k, sum(k) OVER (ORDER BY k),
       sum(k) OVER (ORDER BY k,i ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
FROM (VALUES (1,1),(1,2),(2,3)) t(k,i) ORDER BY k,i;
```

只按 k 排序的默认帧把两个 1 一起计入，累计列为 2、2、4。第二个窗口用 i 确定并列项的次序并按 ROWS 逐行累加，得到 1、2、4。更多帧例子见[相邻行和帧](window-frame.md)。
