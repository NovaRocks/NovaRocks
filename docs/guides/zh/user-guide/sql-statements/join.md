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

# JOIN 与匹配行数

[语句索引](README.md) · [SELECT 查询](select.md) · [聚合函数](../functions/aggregate.md)

一份报表要列出所有地区，包括没有销售的地区。另一份只统计开通销售渠道的地区。第一份要保留未匹配的行，第二份要防止一笔交易被计算多次。以下查询可以直接在[本地实例](../getting-started/README.md)运行。

## 用 LEFT JOIN 保留没有交易的地区

```sql
WITH regions(region) AS (
    VALUES ('Africa'), ('Asia'), ('Europe')
),
sales(id, region, amount) AS (
    VALUES (1, 'Asia', 100), (2, 'Europe', 200), (3, 'Asia', 300)
)
SELECT r.region, count(*) AS joined_rows,
       count(s.id) AS orders, sum(s.amount) AS revenue
FROM regions AS r
LEFT JOIN sales AS s ON s.region = r.region
GROUP BY r.region
ORDER BY r.region;
```

| region | joined_rows | orders | revenue |
|---|---:|---:|---:|
| Africa | 1 | 0 | NULL |
| Asia | 2 | 2 | 400 |
| Europe | 1 | 1 | 200 |

左右两边都叫 `region`，用 `r.region` 和 `s.region` 指定来源。取别名后，在本层查询中用别名限定列。

Africa 没有交易。`LEFT JOIN` 保留这一行，右侧的 `s.id` 和 `s.amount` 都为 NULL。`count(*)` 把这一行也算进去，`count(s.id)` 只数匹配到的非空订单号。这里每笔交易的 `id` 都有值，因此后者才是订单数。没有可加的金额时 `sum` 返回 NULL。

将 `LEFT JOIN` 改成 `INNER JOIN`，只剩 Asia 和 Europe。单写 `JOIN` 也表示内连接。

## 条件放在 ON 还是 WHERE

现在只看金额至少为 250 的交易，同时仍要列出全部地区。把金额条件放进 `ON`。

```sql
WITH regions(region) AS (
    VALUES ('Africa'), ('Asia'), ('Europe')
),
sales(id, region, amount) AS (
    VALUES (1, 'Asia', 100), (2, 'Europe', 200), (3, 'Asia', 300)
)
SELECT r.region, s.id, s.amount
FROM regions AS r
LEFT JOIN sales AS s
  ON s.region = r.region AND s.amount >= 250
ORDER BY r.region, s.id;
```

| region | id | amount |
|---|---:|---:|
| Africa | NULL | NULL |
| Asia | 3 | 300 |
| Europe | NULL | NULL |

Europe 有一笔 200 的交易，却没有达到 250 的交易。它和 Africa 一样保留一行。

把上面的连接条件改成 `ON s.region = r.region`，再在 `ORDER BY` 前加 `WHERE s.amount >= 250`，结果只剩 `Asia, 3, 300`。此时 Europe 的 200 不满足条件，Africa 的 NULL 比较结果为未知，`WHERE` 只保留结果为真的行。即使再加 `OR s.id IS NULL` 也只能找回 Africa，Europe 已经匹配到一笔有编号的交易。

## 为什么总额从 600 变成了 1000

下例中 Asia 有两个渠道，Europe 有一个。按地区连接会让每笔交易与该地区的每个渠道各匹配一次。

```sql
WITH sales(id, region, amount) AS (
    VALUES (1, 'Asia', 100), (2, 'Europe', 200), (3, 'Asia', 300)
),
channels(region, channel) AS (
    VALUES ('Asia', 'shop'), ('Asia', 'web'), ('Europe', 'web')
)
SELECT s.id, s.amount, c.channel
FROM sales AS s
JOIN channels AS c ON c.region = s.region
ORDER BY s.id, c.channel;
```

| id | amount | channel |
|---:|---:|---|
| 1 | 100 | shop |
| 1 | 100 | web |
| 2 | 200 | web |
| 3 | 300 | shop |
| 3 | 300 | web |

现在对 `s.amount` 求和会得到 `100 + 100 + 200 + 300 + 300 = 1000`。排查这类问题时，先去掉聚合，按订单号查看每笔交易匹配了几行。`sum(DISTINCT s.amount)` 会把不同订单的同一金额也合并，不能用来修复这个问题。

如果只需要判断该地区是否有渠道，可以用 `EXISTS`。一笔交易只要找到任一渠道就满足条件。

```sql
WITH sales(id, region, amount) AS (
    VALUES (1, 'Asia', 100), (2, 'Europe', 200), (3, 'Asia', 300)
),
channels(region, channel) AS (
    VALUES ('Asia', 'shop'), ('Asia', 'web'), ('Europe', 'web')
)
SELECT count(*) AS orders, sum(s.amount) AS revenue
FROM sales AS s
WHERE EXISTS (
    SELECT 1 FROM channels AS c WHERE c.region = s.region
);
```

结果回到 3 笔、合计 600。如果要按渠道分摊销售额，还需要每笔订单实际所属的渠道或明确的分摊规则。仅凭地区无法确定订单来自哪个渠道。

试着把两种问题放进同一张报表，见[核对月度销售达成率](monthly-sales.md)。

## 选择连接形式

| 写法 | 保留哪些行 | 查错要点 |
|---|---|---|
| `CROSS JOIN` | 每一对输入组合 | 两侧各 n、m 行会产生 n × m 行，任一侧为空就没有结果 |
| `[INNER] JOIN … ON 条件` | 满足条件的每一对行 | 一行可以匹配多行。用等号时 NULL 不互相匹配 |
| `LEFT [OUTER] JOIN`、`RIGHT [OUTER] JOIN` | 匹配行及指定一侧未命中的行 | 另一侧用 NULL 补齐。外层 WHERE 可能再次剔除补行 |
| `FULL [OUTER] JOIN` | 额外保留两侧未命中行 | 投影两边的键能看出哪边缺失 |
| `JOIN … USING (k)` | 用两侧的同名键匹配 | SELECT * 中该键只输出一次。NATURAL JOIN 目前被拒绝 |

```sql
SELECT a.k,b.k FROM (VALUES 1,2) a(k) FULL OUTER JOIN (VALUES 2,3) b(k)
ON a.k=b.k ORDER BY 1 NULLS LAST;
SELECT * FROM (VALUES 1,2) t(x) LEFT JOIN (VALUES 2,3) u(x) USING (x) ORDER BY 1;
SELECT * FROM (VALUES 1) t(x) CROSS JOIN UNNEST(ARRAY[x,2]) AS u(k) ORDER BY k;
```

依次得到 (1,NULL)、(2,2)、(NULL,3)，单列 1、2，以及 (1,1)、(1,2)。[UNNEST](../functions/collections.md#按位置展开和保留空订单) 可直接接收数组表达式。单独执行 `SELECT x FROM UNNEST(ARRAY[1,2]) AS u(x) ORDER BY x` 得到 1 和 2。引用左表时把展开写在 JOIN 右侧。

### 在 ON 中使用子查询

内连接可以在候选行对上检查子查询。外连接中的每个子查询连同它的比较值只能依赖一侧输入，不同条件可以各读一侧。

```sql
SELECT x, y
FROM (VALUES 1,2) t(x) LEFT JOIN (VALUES 1,2) u(y)
ON x IN (VALUES 1,1) AND y IN (VALUES 2)
ORDER BY x;
```

结果为 (1,2) 和 (2,NULL)。候选中的两个 1 只决定一次命中，未命中时左行仍保留。如果把 ON 改成 `x+y IN (VALUES 2)`，单个成员判断需要两侧输入，返回 `NOT_SUPPORTED`。JSON 成员判断仍限于支持的投影和过滤位置。

### 用 NEAREST 查成交时的最新报价

每笔成交要找同一只股票在成交时或之前的最后一条行情。把股票代码条件写在 `WHERE`，时间方向写在 `MATCH`。

```sql
WITH trades(trade_time, symbol) AS (
    VALUES (TIME '10:03:00', 'A'), (TIME '10:07:00', 'A')
), quotes(quote_time, symbol, price) AS (
    VALUES (TIME '10:00:00', 'A', 100), (TIME '10:05:00', 'A', 105),
           (TIME '10:10:00', 'A', 110)
)
SELECT t.trade_time, q.price
FROM trades t
LEFT JOIN NEAREST (
    FROM quotes q
    WHERE q.symbol = t.symbol
    MATCH q.quote_time <= t.trade_time
) ON TRUE
ORDER BY t.trade_time;
```

10:03 只能选 10:00 的 100。10:07 有两条符合条件的报价，选 10:05 的 105。即使两笔成交的每一列都相同，也各自取一行。把时间条件反写为 `t.trade_time >= q.quote_time`，结果相同。

| 条件 | 选择 | 成交恰好在 10:05 时的价格 |
|---|---|---|
| `q.quote_time < t.trade_time` | 严格早于成交的最后一条 | 100 |
| `q.quote_time <= t.trade_time` | 不晚于成交的最后一条 | 105 |
| `q.quote_time > t.trade_time` | 严格晚于成交的第一条 | 110 |
| `q.quote_time >= t.trade_time` | 不早于成交的第一条 | 105 |

`WHERE` 可以省略。`MATCH` 只能有一个方向比较，恰好一侧要读候选列，且这侧不能同时读成交列。另一侧可以是成交列或固定时间。先按比较所需的公共类型判断是否符合条件，再按候选表达式自身的类型排序。时间相同时只选其中一条完整记录，不保证选哪一条。需要按报价来源打破并列时，可以在比较两侧用可排序的 `ROW` 值指定第二个比较字段。

`LEFT JOIN NEAREST (...) ON TRUE` 保留没有匹配的成交，右列为 NULL。条件为 FALSE 或 NULL 都不算命中。即使右列补空，排序表达式仍可能执行并报错。`JOIN` 和 `INNER JOIN` 同样写 `ON TRUE`，但没有匹配就不返回该成交。`CROSS JOIN` 和逗号连接省略 ON，也只保留命中。不能单独把 NEAREST 用作 FROM 的第一项，也不支持 NATURAL、USING、RIGHT 或 FULL。

内部 `FROM quotes q` 独立解析，只有 WHERE 和 MATCH 可以读取成交。查找名称时先看候选列，再看成交列。外部默认可用 `q.price`。若写成 `) AS best(ts, sym, px) ON TRUE`，外部改用 `best.px`。内部仍用 `q.price`。子查询的适用范围见[迁移说明](../migration/queries.md#from关联和列展开)。

### LATERAL 子查询

`LATERAL (子查询)` 能读取 FROM 中排在它前面的关系，每个左行各得到自己的一组右行。

```sql
SELECT o.k, u.label
FROM (VALUES 1, 1, 2) o(k)
LEFT JOIN LATERAL (
  SELECT r.label FROM (VALUES (1, 'a'), (1, 'b')) r(k, label)
  WHERE r.k = o.k
) u ON TRUE
ORDER BY 1, 2;
```

结果是两行 (1,a)、两行 (1,b) 和一行 (2,NULL)。换成 `CROSS JOIN LATERAL` 并去掉 ON 后，没有匹配的 2 不再出现。只有真正匹配的行才计算右侧表达式，所以补出来的行里连常量列也是 NULL。

| 写法 | 行为 |
|---|---|
| 投影、WHERE、内层 JOIN 和派生表引用左列 | 支持。内层同名列优先，找不到才用左边的列 |
| 不写 LATERAL 的派生表引用左列 | 报 `COLUMN_NOT_FOUND` |
| RIGHT 或 FULL JOIN 的 LATERAL 引用左列 | 报 `INVALID_COLUMN_REFERENCE` |
| 读取左列的子查询含聚合、DISTINCT、ORDER BY、LIMIT、OFFSET 或 FETCH | 支持，见下文 |
| 读取左列的子查询含窗口函数或集合运算 | 报 `NOT_SUPPORTED` |
| LEFT JOIN 的 LATERAL 里还有读取左列的标量子查询或 EXISTS | 报 `NOT_SUPPORTED` |

不读取左列的 LATERAL 等同普通派生表，没有这些限制。

聚合对每个左行单独计算，重复的左行各算各的。没有 GROUP BY 的聚合总有一行结果，明细为空时 `count` 是 0、`sum` 是 NULL。

```sql
SELECT o.k, u.n, u.s
FROM (VALUES 1, 2) o(k)
CROSS JOIN LATERAL (
  SELECT count(*) AS n, sum(d.v) AS s FROM (VALUES (1, 7), (1, NULL)) d(k, v)
  WHERE d.k = o.k
) u
ORDER BY 1;
```

结果是 (1,2,7) 和 (2,0,NULL)。写了 GROUP BY 时，没有明细的左行没有组，CROSS JOIN 不输出它，LEFT JOIN 补一行 NULL。

这些写法报 `NOT_SUPPORTED`：

- 读取左列的子查询使用 ROLLUP、CUBE 或 GROUPING SETS。
- 左边有不能比较的列，例如 `HyperLogLog`，而聚合读取左列。
- LEFT JOIN 的子查询带 GROUP BY 或 DISTINCT，但读取左列的条件不是等值比较，或者聚合参数和分组键读取左列。
- LEFT JOIN 的子查询没有 GROUP BY 却带 HAVING。

排序和取行也按左行计算。下面为每个 k 取最小的 v，重复的左行各取各的：

```sql
SELECT o.k, u.v
FROM (VALUES 1, 1, 2, 3) o(k)
LEFT JOIN LATERAL (
  SELECT d.v FROM (VALUES (1, 1), (1, 2), (2, 3)) d(k, v)
  WHERE d.k = o.k ORDER BY d.v LIMIT 1
) u ON u.v > 1
ORDER BY 1;
```

结果是两行 (1,NULL)、一行 (2,3) 和一行 (3,NULL)。k 为 1 时先取出 1，再被 ON 拒绝，不会换成 2。需要先筛选再取行时，把条件写进子查询的 WHERE。

子查询的投影在取行之前计算，没被取中的行除以零也会报错。把除法移到外层 SELECT 就只计算取中的行。

LEFT JOIN 可以直接展开左边的数组，空数组和 NULL 数组补一行 NULL：

```sql
SELECT t.k, u.x
FROM (VALUES (1, ARRAY[2, 1, 1]), (2, ARRAY[])) t(k, a)
LEFT JOIN LATERAL (
  SELECT x FROM UNNEST(a) e(x) ORDER BY x FETCH FIRST ROW WITH TIES
) u ON TRUE
ORDER BY 1, 2;
```

结果是两行 (1,1) 和一行 (2,NULL)。

LATERAL 里还可以再写 LATERAL。内层读取左列又自带 LIMIT、OFFSET 或 FETCH 时报 `NOT_SUPPORTED`，外层取行不受影响。

LEFT JOIN 的取行还有这些限制，违反时报 `NOT_SUPPORTED`：

- 读取左列的条件只能是等值比较，排序键不能读取左列。
- 展开左边数组的子查询不能带 WHERE 或 OFFSET，ON 只能是 TRUE。
