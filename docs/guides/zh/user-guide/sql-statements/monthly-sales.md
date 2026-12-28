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

# 核对月度销售达成率

[用户手册](../README.md) · [SELECT 查询](select.md) · [JOIN 与匹配行数](join.md) · [函数与运算符](../functions/README.md)

2025 年 2 月，Asia 有两笔销售，合计 400，月目标 500，达成率是 80%。如果一个地区没有订单、目标为零，或者一笔金额录错了，报表应该显示什么？

打开[本机实例的 SQL 客户端](../getting-started/README.md#4-执行查询)。下面两条查询各自带有完整数据，直接复制即可运行。不会创建表或改动现有数据。金额使用同一币种的整数单位。

## 先核对本月的订单

在入门示例的三笔订单上再加三笔。4 号和 5 号属于 Oceania，其中 5 号的金额填成了 `bad`。6 号属于 Asia，日期为 3 月 1 日。

```sql
WITH orders(id, region, sale_date, amount_text) AS (
    VALUES
        (1, 'Asia',    DATE '2025-02-01', '100'),
        (2, 'Europe',  DATE '2025-02-08', '200'),
        (3, 'Asia',    DATE '2025-02-28', '300'),
        (4, 'Oceania', DATE '2025-02-12', '50'),
        (5, 'Oceania', DATE '2025-02-13', 'bad'),
        (6, 'Asia',    DATE '2025-03-01', '900')
),
parsed AS (
    SELECT id, region, try_cast(trim(amount_text) AS INTEGER) AS amount
    FROM orders
    WHERE sale_date >= DATE '2025-02-01'
      AND sale_date <  DATE '2025-03-01'
)
SELECT region, count(*) AS orders_seen,
       count(*) - count(amount) AS invalid_amounts,
       sum(amount) AS known_revenue
FROM parsed
GROUP BY region
ORDER BY region;
```

| region | orders_seen | invalid_amounts | known_revenue |
|---|---:|---:|---:|
| Asia | 2 | 0 | 400 |
| Europe | 1 | 0 | 200 |
| Oceania | 2 | 1 | 50 |

核对下面三个数字，再计算达成率。

1. **5 笔订单**。日期范围包含 2 月 1 日，排除 3 月 1 日。6 号的 900 不属于本月。
2. **1 笔金额异常**。`try_cast` 将 `bad` 转成 NULL。用总行数减去金额非空的行数，能同时查出缺失和转换失败的金额。要分开统计这两类问题，见[检查原始金额](../functions/scalar.md#区分转换失败和业务默认值)。
3. **已知销售额为 650**。`sum` 跳过 NULL，Oceania 只有 4 号的 50 进入总和。第 5 笔金额仍待核实，不能把 650 当作全月最终总额。

## 再按目标清单生成报表

本例假设订单已完整到齐，每个地区只有一条月度目标记录。月报按以下约定出数。

| 情况 | 销售额 | 达成率 |
|---|---|---|
| 有订单且金额完整，目标大于零 | 当月合计 | 销售额除以目标，换算成百分比 |
| 没有订单，目标大于零 | 0 | 0% |
| 目标为零，金额完整 | 保留销售额 | NULL |
| 有订单但金额不完整 | NULL | NULL |

先把订单汇总到每个地区一行，再从目标清单出发做 [LEFT JOIN](join.md#用-left-join-保留没有交易的地区)。这样即使订单表里没有 Africa，月报也会保留它。

<!-- example:report-totals -->

```sql
WITH goals(region, goal) AS (
    VALUES ('Africa', 250), ('Asia', 500), ('Europe', 0), ('Oceania', 250)
),
orders(id, region, sale_date, amount_text) AS (
    VALUES
        (1, 'Asia',    DATE '2025-02-01', '100'),
        (2, 'Europe',  DATE '2025-02-08', '200'),
        (3, 'Asia',    DATE '2025-02-28', '300'),
        (4, 'Oceania', DATE '2025-02-12', '50'),
        (5, 'Oceania', DATE '2025-02-13', 'bad'),
        (6, 'Asia',    DATE '2025-03-01', '900')
),
parsed AS (
    SELECT id, region, try_cast(trim(amount_text) AS INTEGER) AS amount
    FROM orders
    WHERE sale_date >= DATE '2025-02-01'
      AND sale_date <  DATE '2025-03-01'
),
monthly AS (
    SELECT region, count(*) AS orders_seen,
           count(*) - count(amount) AS invalid_amounts,
           sum(amount) AS known_revenue
    FROM parsed
    GROUP BY region
),
report AS (
    SELECT g.region, g.goal,
           coalesce(m.orders_seen, 0) AS orders_seen,
           coalesce(m.invalid_amounts, 0) AS invalid_amounts,
           CASE WHEN m.invalid_amounts > 0 THEN NULL
                ELSE coalesce(m.known_revenue, 0)
           END AS revenue
    FROM goals AS g
    LEFT JOIN monthly AS m ON m.region = g.region
)
SELECT region, orders_seen, invalid_amounts, revenue, goal,
       round(100.0 * CAST(revenue AS DOUBLE) / nullif(goal, 0), 1) AS pct
FROM report
ORDER BY region;
```

<!-- example:sales-table -->

| region | orders_seen | invalid_amounts | revenue | goal | pct |
|---|---:|---:|---:|---:|---:|
| Africa | 0 | 0 | 0 | 250 | 0.0 |
| Asia | 2 | 0 | 400 | 500 | 80.0 |
| Europe | 1 | 0 | 200 | 0 | NULL |
| Oceania | 2 | 1 | NULL | 250 | NULL |

`pct` 已是百分数，80.0 表示 80%。看到 NULL 时，先看 `invalid_amounts`，再看 `goal`。

- **Europe** 的一笔 200 完整有效。`nullif(goal, 0)` 把分母置为 NULL，保留了销售额。
- **Oceania** 有一笔异常。`CASE` 在计算达成率前将销售额置为 NULL。直接用已知的 50 除以 250 会给出误导性的 20%。
- **Africa** 完全没有匹配的订单分组，报表才将它的销售额补成 0。如果源数据尚未到齐，应先核实数据完整性。

## 每次只改一处，检查结果

从第二条查询的原始版本开始，分别尝试下列改动。每次先预测受影响的地区，再运行 SQL。

| 改动 | 应观察到的结果 |
|---|---|
| 把 5 号金额从 `'bad'` 改成 `'150'` | Oceania 异常数变为 0，销售额变为 200，达成率为 80% |
| 把 Europe 的目标从 0 改成 400 | Europe 的销售额仍为 200，达成率变为 50% |
| 将日期上界从 `<` 改为 `<=` | 误计 3 月 1 日的 900，Asia 的销售额变为 1300，达成率变为 260% |
| 把 `LEFT JOIN` 改成 `INNER JOIN` | Africa 消失，另外三个地区的结果不变 |

## 换成自己的表

将 `orders` 换成[实际订单表](../getting-started/first-iceberg-table.md)，将 `goals` 换成同一月份的目标清单。先检查两件事。

- **一笔订单会出现几次？** 本例每行是一笔订单。如果表里每行是一件商品，先确认金额代表商品小计还是整单总额。商品小计可以按订单号求和，重复记录的整单总额只能计一次。若金额列已经是数值，可以省去文本转换。
- **目标清单能否覆盖所有地区？** 目标清单决定报表行数。同一地区出现两次会产生两行，完全没有目标记录的地区不会出现在报表中。先核对地区键和月份，再用[连接明细](join.md#为什么总额从-600-变成了-1000)排查重复。

本例使用 DATE 列。切换月份时同时修改起止日期和目标清单。处理时间戳时先确定报表使用的时区，再划分月份。

切换服务端时可按[Trino 484 月报迁移](../migration/monthly-report.md)复核逐单结果、并列名次和物化视图的时效。
