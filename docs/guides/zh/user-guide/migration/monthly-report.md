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

# 从 Trino 484 迁移销售月报

[原始月报](../sql-statements/monthly-sales.md) · [结果核对](results.md) · [切换和回退](cutover.md)

这笔生意按营业日结算。2025 年 2 月，Asia 两笔合计 400，目标 500，达成率 80%。如果切换后也显示 80%，还要查金额异常、无订单地区和零目标。先在两个服务端分别运行下面的无湖查询。所有数字使用同一币种的整数单位，订单号约定为不含换行的 ASCII 文本。

## 从六笔订单算出独立预期

| 订单 | 地区 | 原文 | 2 月入选 | 截至该订单的已知金额 |
|---|---|---|---|---:|
| 1 | Asia | 100 | 是 | 100 |
| 2 | Europe | 200 | 是 | 300 |
| 3 | Asia | 300 | 是 | 600 |
| 4 | Oceania | 50 | 是 | 650 |
| 5 | Oceania | bad | 是，金额待核 | 650 |
| 6 | Asia | 900 | 否，3 月 1 日 | 不进入二月 |

按订单号排序便于核账，和按交易时间累计的顺序不同。这里的 valid 只检查订单编码。第 5 笔编码正确，金额无效，仍须保留在订单数里。

## Trino 484 源查询

<!-- example:report-source -->

```sql
WITH orders(id,code,region,d,raw_amount) AS (VALUES
 (1,'xy123','Asia',DATE '2025-02-01','100'),
 (2,'ab234','Europe',DATE '2025-02-08','200'),
 (3,'ab345','Asia',DATE '2025-02-28','300'),
 (4,'cy456','Oceania',DATE '2025-02-12','50'),
 (5,'cd567','Oceania',DATE '2025-02-13','bad'),
 (6,'xy678','Asia',DATE '2025-03-01','900'))
SELECT id,regexp_like(code,'^[a-z]+[0-9]{3}$') AS valid,
       try_cast(trim(raw_amount) AS INTEGER) AS amount,
       sum(try_cast(trim(raw_amount) AS INTEGER)) OVER
         (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running
FROM orders WHERE d>=DATE '2025-02-01' AND d<DATE '2025-03-01'
ORDER BY id;
```

[Trino 484 的正则说明](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/functions/regexp.md)将包含匹配和整串匹配分开。源查询用首尾锚点校验完整的订单号。NovaRocks 可直接执行这条查询，`{3}` 要求恰好三位数字。下面保留使用 `regexp_extract` 的等价写法，方便核对已有报表。在本例的非空、无换行输入上，两条查询应得到相同的五行。

## NovaRocks 目标查询

<!-- example:report-target -->

```sql
WITH orders(id,code,region,d,raw_amount) AS (VALUES
 (1,'xy123','Asia',DATE '2025-02-01','100'),
 (2,'ab234','Europe',DATE '2025-02-08','200'),
 (3,'ab345','Asia',DATE '2025-02-28','300'),
 (4,'cy456','Oceania',DATE '2025-02-12','50'),
 (5,'cd567','Oceania',DATE '2025-02-13','bad'),
 (6,'xy678','Asia',DATE '2025-03-01','900'))
SELECT id,coalesce(regexp_extract(code,'[a-z]+[0-9][0-9][0-9]')=code,false) AS valid,
       try_cast(trim(raw_amount) AS INTEGER) AS amount,
       sum(try_cast(trim(raw_amount) AS INTEGER)) OVER
         (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running
FROM orders WHERE d>=DATE '2025-02-01' AND d<DATE '2025-03-01'
ORDER BY id;
```

预期只有 1 至 5，编码校验都为 true。第 5 行 amount 为 NULL。这里输入编码必填，缺失也按不合格处理。允许缺失且须保留 NULL 时改用[三态校验](../functions/strings.md#清洗订单号)。不要用只匹配前缀的表达式，xy123! 会被误收。要求前后查找或保留复杂反向引用语义时先停止替换。

再直接运行[原始月报的两段完整 SQL](../sql-statements/monthly-sales.md#先核对本月的订单)，保持其中的目标清单和按地区汇总。逐列比较 NULL 和数值，再比较显示格式。

<!-- example:sales-table -->

| 地区 | 订单 | 异常 | 销售额 | 目标 | 达成率 |
|---|---:|---:|---:|---:|---:|
| Africa | 0 | 0 | 0 | 250 | 0.0% |
| Asia | 2 | 0 | 400 | 500 | 80.0% |
| Europe | 1 | 0 | 200 | 0 | NULL |
| Oceania | 2 | 1 | NULL | 250 | NULL |

Africa 来自目标清单。Europe 要保护零分母。Oceania 有 50 的已知销售额，但第 5 笔未核实，最终金额和比率都留空。先过滤坏金额会让订单数降到 1，且错误地显示 20%。

## 先定位错误，再讨论写法

1. **删掉日期上界。** 在目标查询中只去掉 `AND d<DATE '2025-03-01'`。前五行完全相同，第 6 笔让累计升至 1550。Asia 变成 1300，达成率变为 260%。时间戳输入要先用[营业时区半开区间](../functions/datetime.md#比较-utc-分区与上海营业月)。
2. **在汇总前连接一对多明细。** 下例故意让订单 1 有两个商品。观察错误总额与按订单计算的名次。

```sql
WITH orders(id,code,region,d,raw_amount) AS (VALUES
 (1,'xy123','Asia',DATE '2025-02-01','100'),
 (2,'ab234','Europe',DATE '2025-02-08','200'),
 (3,'ab345','Asia',DATE '2025-02-28','300'),
 (4,'cy456','Oceania',DATE '2025-02-12','50'),
 (5,'cd567','Oceania',DATE '2025-02-13','bad'),
 (6,'xy678','Asia',DATE '2025-03-01','900')), detail(id,sku) AS (VALUES (1,11),(1,12),(3,31)),
monthly AS (
 SELECT region,count(*) AS n FROM orders
 WHERE d>=DATE '2025-02-01' AND d<DATE '2025-03-01' GROUP BY region
), expanded AS (
 SELECT sum(try_cast(raw_amount AS INTEGER)) AS joined
 FROM orders o LEFT JOIN detail x ON o.id=x.id
 WHERE region='Asia' AND d>=DATE '2025-02-01' AND d<DATE '2025-03-01'
)
SELECT region,n,rank() OVER (ORDER BY n DESC) AS r,joined AS wrong_asia
FROM monthly CROSS JOIN expanded ORDER BY n DESC,region;
```

wrong_asia 三行均为 500。多出来的 100 发生在订单 1，按订单求和前先把明细汇总到每单一行。按订单数取全部首名时保留 Asia、Oceania，并列后 Europe 为第 3。只取一个地区时另定决胜键。外层排序不会拆散排名的并列。

| 需要迁移的部分 | 判定方法 |
|---|---|
| try_cast、round、sum | 整数样本可直接对账。出现两笔 1.005 时，先定逐笔 2.02 或汇总 2.01，再看[金额核算](../functions/aggregate.md#为什么同一张报表差一分钱) |
| json_extract_scalar、json_extract | 金额文本可直接用前者。后者不支持，提取子文档另查 JSON_QUERY。先区分[成员缺失与原文错误](results.md#json_extract-和-json_extract_scalar)，避免把第 5 笔坏金额计为零 |
| UNNEST、rank | 先核[数组行数](../functions/collections.md#一张订单应当展开几行)，再看[并列与累计](../functions/window-frame.md#按天累计和按单累计) |
| sorted_by、目标文件大小 | 先核[普通表范围](../connectors/iceberg/table-property-index.md)。不能把 MV 的存储选项移到普通表 |

## 有湖时再查一次新鲜度

仅在 NovaRocks 启用[受管物化视图](../connectors/iceberg/materialized-views.md#先启用存储表能力)的独占 REST Schema 中运行。需要建表、读写、刷新与删除权限。保留原文诊断，这里只写转换后的金额。视图故意不按月限制。

```sql
CREATE TABLE sales (id INTEGER,region VARCHAR,d DATE,amount INTEGER) WITH (format_version=3);
INSERT INTO sales VALUES (1,'Asia',DATE '2025-02-01',100),
 (2,'Europe',DATE '2025-02-08',200),(3,'Asia',DATE '2025-02-28',300),
 (4,'Oceania',DATE '2025-02-12',50),(5,'Oceania',DATE '2025-02-13',NULL);
CREATE MATERIALIZED VIEW mv_sales AS SELECT region,sum(amount) AS known FROM sales GROUP BY region;
REFRESH MATERIALIZED VIEW mv_sales;
SELECT snapshot_id FROM "sales$refs";
SELECT * FROM mv_sales ORDER BY region;
EXPLAIN SELECT region,sum(amount) AS known FROM sales GROUP BY region;
INSERT INTO sales VALUES (6,'Asia',DATE '2025-03-01',900);
SELECT snapshot_id FROM "sales$refs";
SELECT * FROM mv_sales ORDER BY region;
EXPLAIN SELECT region,sum(amount) AS known FROM sales GROUP BY region;
REFRESH MATERIALIZED VIEW mv_sales;
SELECT * FROM mv_sales ORDER BY region;
EXPLAIN SELECT region,sum(amount) AS known FROM sales GROUP BY region;
SELECT region,sum(amount),count(*)-count(amount) AS missing FROM sales
WHERE d>=DATE '2025-02-01' AND d<DATE '2025-03-01' GROUP BY region ORDER BY region;
```

两次刷新均返回 3。首次发布后原查询命中 `rewritten with mv: mv_sales`，Asia 为 400。追加后基表头改变，默认时效下点查显示 1300，计划回到基表。再刷新后命中改写，仍显示 1300。最后按月过滤才恢复 400，并识别 Oceania 一个空金额。即使数据已刷新，这个视图缺少月份和异常数，也不能直接代替原月报。

采用非零宽限时，还要用[关闭改写的对照](../connectors/iceberg/materialized-views.md#有宽限时为什么直查也只有四行)。保存基表头、定义、刷新计数、计划和实际行集。确认发布状态后依次执行 `DROP MATERIALIZED VIEW mv_sales` 和 `DROP TABLE sales`。切换时只要订单、异常、名次或时效对不上，就先保留原报表入口。

[首次核对记录](https://github.com/NovaRocks/NovaRocks/blob/1910350bfa0eaff81bbf2e415ac689e9f19adb83/docs/guides/zh/user-guide/migration/monthly-report.md)中，Trino 484 和当时的 NovaRocks 在这组输入上得到一致的目标查询、重复明细、缺失上界和两条月报结果。复验本版时，前两段编码校验都可以直接在目标端运行。改用其他正则函数要[分别检查模式](expressions.md#正则表达式)。本页的湖上刷新与计划仅用于验证 NovaRocks。
