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

# 窗口边界、相邻行与分布

[函数分类](README.md) · [完整签名](index.md) · [表达式与类型](../sql-language/README.md)

[窗口函数入门](window.md)介绍分区、累计与并列排名。下面把同一组输入按编号排序，观察窗口中的哪些行参与计算。

## 比较相邻两行

`lag` 取之前的行，`lead` 取之后的行。第二个参数是偏移量，第三个参数处理目标位置超出分区的情况。

```sql
SELECT id, x,
       lag(x) OVER (ORDER BY id) AS prev_x,
       lead(x, 1, 0) OVER (ORDER BY id) AS next_x
FROM (VALUES (1,10),(2,30),(3,20)) t(id,x)
ORDER BY id;
```

第一行没有前项，prev_x 为 NULL。第二行两侧是 10 和 20。最后一行没有后项，next_x 为 0。第三个参数不会替换目标行本身的空值。

## 当前帧与整个分区

`first_value` 和 `last_value` 返回窗口帧内的首尾值。[nth_value](window.md#nth_value) 从帧首数到指定位置。`ROWS` 的边界按排序后的行位置计算。多个调用可以用 `OVER w` 共用同一个 `WINDOW w AS (...)` 定义。

```sql
SELECT id,
       first_value(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS first_x,
       last_value(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS so_far,
       last_value(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS final_x
FROM (VALUES (1,10),(2,30),(3,20)) t(id,x)
ORDER BY id;
```

第一列窗口结果恒为 10。以当前行为止时，尾值随行变化为 10、30、20。把终点延伸到分区末尾后，每行都能看到最后的 20。

## 分桶、相对排名和累计占比

`ntile` 按排序位置把行分成若干组。`percent_rank` 按名次计算相对位置。`cume_dist` 计入与当前值并列的全部行。

```sql
SELECT id, x, ntile(2) OVER (ORDER BY x,id) AS bucket,
       percent_rank() OVER (ORDER BY x) AS pct,
       cume_dist() OVER (ORDER BY x) AS cumulative
FROM (VALUES (1,10),(2,10),(3,20),(4,30)) t(id,x)
ORDER BY x,id;
```

两个 10 都在第一桶。它们的相对名次是 0，累计占比已经是 2/4。20 的相对名次为 (3−1)/(4−1)，累计占比是 3/4。最后一行两项都为 1。只在分桶时用 id 来决定并列值的先后，否则并列关系也会改变。

## 同一天的订单为何累计值相同

沿用[五笔订单](collections.md#一张订单应当展开几行)。按数量与单价成对展开后有九行。给 3 和 5 标记地区 B，其余为 A。只有订单 10 在第二天。先核地区日汇总，再按订单做窗口。

### 明细、日汇总和小计

```sql
WITH orders(id,qty,price) AS (VALUES
 (1,ARRAY[2,3],ARRAY[10,5]),
 (3,CAST(NULL AS ARRAY(INTEGER)),CAST(NULL AS ARRAY(INTEGER))),
 (5,ARRAY[],ARRAY[]),
 (9,ARRAY[1,2,3],ARRAY[10,NULL]),
 (10,ARRAY[2,1],ARRAY[7,7])),
lines AS (SELECT id, n, p, n*p AS amount,
                 IF(id IN (3,5),'B','A') AS region,
                 IF(id=10,2,1) AS day_no
          FROM orders LEFT JOIN UNNEST(qty,price) u(n,p) ON TRUE)
SELECT region,day_no,count(*),count(DISTINCT id),count(amount),sum(amount),
       array_agg(id ORDER BY id) FILTER (WHERE amount IS NOT NULL)
FROM lines GROUP BY GROUPING SETS ((region,day_no),(region),())
ORDER BY region NULLS LAST,day_no NULLS LAST;
WITH orders(id,qty,price) AS (VALUES
 (1,ARRAY[2,3],ARRAY[10,5]),
 (3,CAST(NULL AS ARRAY(INTEGER)),CAST(NULL AS ARRAY(INTEGER))),
 (5,ARRAY[],ARRAY[]),
 (9,ARRAY[1,2,3],ARRAY[10,NULL]),
 (10,ARRAY[2,1],ARRAY[7,7])),
lines AS (SELECT id, n, p, n*p AS amount,
                 IF(id IN (3,5),'B','A') AS region,
                 IF(id=10,2,1) AS day_no
          FROM orders LEFT JOIN UNNEST(qty,price) u(n,p) ON TRUE)
SELECT region,day_no,count(*),count(DISTINCT id),sum(amount)
FROM lines WHERE p IS NOT NULL GROUP BY region,day_no ORDER BY region,day_no;
```

| 范围 | 展开行 | 不同订单 | 有金额的行 | 已知金额 | 按 ID 排好的有效明细 |
|---|---:|---:|---:|---:|---|
| A 第一天 | 5 | 2 | 3 | 45 | [1,1,9] |
| A 第二天 | 2 | 1 | 2 | 21 | [10,10] |
| A 小计 | 7 | 3 | 5 | 66 | [1,1,9,10,10] |
| B 第一天 | 2 | 2 | 0 | NULL | NULL |
| B 小计 | 2 | 2 | 0 | NULL | NULL |
| 总计 | 9 | 5 | 5 | 66 | [1,1,9,10,10] |

GROUPING SETS 同时计算日、地区和全局三层。这里源键非空，输出的空键来自小计层。外层 NULLS LAST 将小计排在明细后，聚合内 ORDER BY 决定数组元素顺序。订单 1 的两行均有效，DISTINCT 只应用于订单计数。重复并不意味着重复收费。去掉聚合内顺序时按成员与重复次数核对。

FILTER 只影响该项聚合。第二句用 WHERE 提前去掉未知价格，A 第一天只剩三行，B 也消失了。A 仍有 66，不能由金额相同推出分母相同。B 有两笔订单却都没有可加的金额，不能当成零销售。以下空输入不分组时得到 (0,NULL)，按 g 分组时没有结果行。

```sql
SELECT count(*),sum(a) FROM (VALUES 1) t(a) WHERE false;
SELECT g,sum(a) FROM (VALUES ('X',1)) t(g,a) WHERE false GROUP BY g;
```

### 按天累计和按单累计

```sql
WITH orders(id,qty,price) AS (VALUES
 (1,ARRAY[2,3],ARRAY[10,5]),
 (3,CAST(NULL AS ARRAY(INTEGER)),CAST(NULL AS ARRAY(INTEGER))),
 (5,ARRAY[],ARRAY[]),
 (9,ARRAY[1,2,3],ARRAY[10,NULL]),
 (10,ARRAY[2,1],ARRAY[7,7])),
lines AS (SELECT id, n, p, n*p AS amount,
                 IF(id IN (3,5),'B','A') AS region,
                 IF(id=10,2,1) AS day_no
          FROM orders LEFT JOIN UNNEST(qty,price) u(n,p) ON TRUE), per_order AS (
 SELECT region,day_no,id,sum(amount) AS paid,count(p) AS known
 FROM lines GROUP BY region,day_no,id)
SELECT region,day_no,id,paid,known,
       sum(paid) OVER(PARTITION BY region ORDER BY day_no) AS peers,
       sum(paid) OVER(PARTITION BY region ORDER BY day_no,id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running,
       rank() OVER(PARTITION BY region ORDER BY known DESC) AS r,
       dense_rank() OVER(PARTITION BY region ORDER BY known DESC) AS dr,
       row_number() OVER(PARTITION BY region ORDER BY known DESC,id) AS seq
FROM per_order ORDER BY region,day_no,id;
```

| 地区 | 日 | 订单 | 已知金额 | 已知价格数 | 默认帧 | 按日和订单的 ROWS | rank | dense_rank | row_number |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A | 1 | 1 | 35 | 2 | 45 | 35 | 1 | 1 | 1 |
| A | 1 | 9 | 10 | 1 | 45 | 45 | 3 | 2 | 3 |
| A | 2 | 10 | 21 | 2 | 66 | 66 | 1 | 1 | 2 |
| B | 1 | 3 | NULL | 0 | NULL | NULL | 1 | 1 | 1 |
| B | 1 | 5 | NULL | 0 | NULL | NULL | 1 | 1 | 2 |

只按日排序时，默认帧包含同日并列行，第一天两行都看到 35+10。加订单号并按 ROWS 截到当前行，才有明确的第一笔 35。排名按已知价格数计算。A 区保留所有第一名选 1 和 10，只取一笔用确定的 seq=1 选 1。若给 rank 也补唯一键就会拆散并列。先在子查询算排名，再在外层筛选。B 是否参与排名需由报表决定。

### 按行、同伴组或键值划定帧

同一分区内，按所有窗口排序键比较相等的行称为同伴。没有排序键时，整个分区都是同伴。下例中前两笔订单同一天，第三笔与它们相隔三天。

```sql
SELECT id,
       sum(amount) OVER (ORDER BY d,id ROWS 1 PRECEDING) AS two_orders,
       sum(amount) OVER (ORDER BY d GROUPS 1 PRECEDING) AS two_trading_days,
       sum(amount) OVER (ORDER BY d RANGE INTERVAL '1' DAY PRECEDING) AS two_calendar_days
FROM (VALUES (1,DATE '2024-03-01',10), (2,DATE '2024-03-01',20),
             (3,DATE '2024-03-04',40)) t(id,d,amount)
ORDER BY id;
```

| id | 最近两笔 | 最近两个有订单的日期 | 当天和前一天 |
|---|---|---|---|
| 1 | 10 | 30 | 30 |
| 2 | 30 | 30 | 30 |
| 3 | 60 | 70 | 40 |

省略终点时，帧到 CURRENT ROW 为止。ROWS 按行数移动，GROUPS 按同伴组数移动。两者都可以用当前行的整数或小数位数为零的 DECIMAL 列作偏移。GROUPS 带偏移时必须排序。RANGE 带偏移时只能有一个排序键，数值键使用数值偏移，日期时间键使用相容的 INTERVAL。降序时 PRECEDING 指向较大的键值。排序键为 NULL 时，有界的 RANGE 端点落在 NULL 同伴组的边界。偏移为负数或 NULL 会报 INVALID_WINDOW_FRAME。

### 从帧中排除行

用 `(id,k)=(1,1),(2,1),(3,2)`，按 k 排序。下面的窗口覆盖整个分区。前两行互为同伴，第三行只有自己。

```sql
SELECT id,
       count(*) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE GROUP) AS outside_group,
       count(*) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES) AS keep_self
FROM (VALUES (1,1),(2,1),(3,2)) t(id,k)
ORDER BY id;
```

EXCLUDE GROUP 删除当前同伴组，计数为 1、1、2。EXCLUDE TIES 在组内保留当前行，计数为 2、2、3。当前行原本就在帧外时不会加回。EXCLUDE CURRENT ROW 只删除当前行，本例计数均为 2。默认的 EXCLUDE NO OTHERS 保留整个帧。首尾值和第 N 项在排除后的行中取值。

### 按另一列排序并去重

`OVER` 中的排序决定窗口包含哪些行。对 `array_agg` 和 `listagg`，函数内的排序键还参与去重，随后决定输出顺序。

```sql
SELECT i, array_agg(DISTINCT v ORDER BY k) OVER w AS items,
       listagg(DISTINCT v, '|') WITHIN GROUP (ORDER BY k) OVER w AS labels
FROM (VALUES (1,'b',2),(2,'b',1),(3,'a',3),(4,'b',1),(5,NULL,0)) t(i,v,k)
WINDOW w AS (ORDER BY i ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
ORDER BY i;
```

第 3 行中，两个 b 的 k 分别是 2 和 1，拼接结果是 `b|b|a`。第 4 行中，两个 b 的 k 都是 1，只保留一个，得到 `b|a`。第 5 行的数组为 `[NULL,'b','a']`，拼接时跳过 NULL，仍得到 `b|a`。

JSON 可以作为数组元素参与去重，不能作为排序键。若要只按值去重，可在函数中按值本身排序。去掉 OVER 后，普通分组要求 DISTINCT 聚合的排序表达式出现在实参中。

### 累计与滚动去重计数

`count(DISTINCT x)` 统计当前帧内不同的非空值。`count_if(DISTINCT p)` 在帧内有 TRUE 时返回 1，否则返回 0。两者在空帧上都返回 0。需要对多个字段一起去重时，用 `ROW(a,b)` 作为一个实参。ROW 的某个字段为 NULL 时，ROW 自身仍可参与计数。

```sql
SELECT seq, user_id,
       count(DISTINCT user_id) OVER (ORDER BY seq ROWS UNBOUNDED PRECEDING) AS cumulative_uv,
       count(DISTINCT user_id) OVER w AS rolling_uv,
       count_if(DISTINCT paid) OVER w AS has_payment
FROM (VALUES (1,'A',true),(2,'B',true),(3,'A',false),
             (4,'C',NULL),(5,'C',false),(6,NULL,true)) t(seq,user_id,paid)
WINDOW w AS (ORDER BY seq ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
ORDER BY seq;
```

累计人数依次是 1、2、2、3、3、3。最近三行的人数是 1、2、2、3、2、1。第 4 行移出第一次出现的 A，窗口里还有另一个 A。第 6 行的匿名访问不增加人数，但付款标记仍使 `has_payment` 从 0 变为 1。整分区回连只能复现范围固定的计数，不能用来计算这里的滚动人数。

### 滚动去重求和与均值

每个窗口帧里，相同的非空报价只参与一次计算。没有有效报价时，两列都返回 NULL。

```sql
SELECT seq, price, sum(DISTINCT price) OVER w AS total,
       avg(DISTINCT price) OVER w AS mean_price
FROM (VALUES (1,1),(2,1),(3,3),(4,NULL),(5,3),(6,1)) t(seq,price)
WINDOW w AS (ORDER BY seq ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
ORDER BY seq;
```

最近三行的和依次为 1、1、4、4、3、4，均值为 1、1、2、2、3、2。第 4 行移出了第一笔 1，第二笔 1 还在帧内。到第 5 行，两笔 3 只贡献一次。使用 `EXCLUDE` 时只对保留的行去重，进入下一分区后重新计算。

整数输入的和为 BIGINT，均值为 DOUBLE。REAL 和 DOUBLE 各自保留输入类型。DECIMAL(p,s) 的和为 DECIMAL(38,s)，均值为 DECIMAL(p,s)。[聚合函数](aggregate.md#avg)列出了舍入和扩大输入精度的示例。普通滑动聚合可能从前一帧撤回旧值，去重窗口移出旧值时会重新累加。浮点舍入和整数中间越界都受运算次序影响。

窗口内的 SUM 和 AVG 接受一个数值实参。不能附加 `FILTER`、`IGNORE NULLS`、`RESPECT NULLS` 或嵌套窗口。分组去重策略不改变帧内去重规则。

### 按观测对去重

同一读数可能对应不同的负载。计算读数的方差只对读数去重。计算协方差时，只要一列为 NULL，就跳过整对。两列的值都相同才算重复。

```sql
SELECT i, var_pop(DISTINCT y) OVER w AS vy,
       covar_samp(DISTINCT y,x) OVER w AS sample_covariance
FROM (VALUES (1,1e0,2e0),(2,1e0,3e0),(3,1e0,2e0),(4,3e0,4e0)) t(i,y,x)
WINDOW w AS (ORDER BY i ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
ORDER BY i;
```

总体方差依次为 0、0、0、1，样本协方差依次为 NULL、0、0、1。第 3 行的读数只有一个，完整观测却有两对。第 4 行移出了第一对 (1,2)，第 3 行的 (1,2) 还在帧内。输入转换可能改变不同观测的数量，详见[统计函数的实参类型](statistics.md#实参类型与样本数)。

### 同分时选择哪一行

查看最近三次质检的最高分和对应设备。按唯一的 `i` 排列输入，让同分时先进入当前帧的设备胜出。

```sql
SELECT i, max(DISTINCT score) OVER w AS high_score,
       max_by(DISTINCT device, score) OVER w AS device_at_high_score
FROM (VALUES (1,'A',9),(2,'B',9),(3,'A',9),(4,'C',3),(5,NULL,10))
     t(i,device,score)
WINDOW w AS (ORDER BY i ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
ORDER BY i;
```

前三行都返回 9 和 A。第 4 行的帧依次是 B、A、C，B 和 A 同为 9 分，先遇到的 B 胜出。第 5 行的 10 分获胜，设备名为 NULL。若窗口排序不能确定同分记录的先后，就不能依赖某台设备一定胜出。

`min_by` 和 `max_by` 的 DISTINCT 作用于完整的值和键。两者都要能判断相等，只有键需要能排序。比较键为 NULL 时跳过该行。函数括号里的 ORDER BY 不能用来指定同分优先级。请在 OVER 中写明顺序。

`bool_and`、`every`、`bool_or` 和单参数 `min`、`max` 也支持窗口 DISTINCT。它们忽略 NULL，空帧或全为 NULL 的帧返回 NULL。单参数极值窗口仍不支持 VARBINARY 和 UUID。`min(x, n)` 和 `max(x, n)` 的窗口写法不支持 DISTINCT。

### 滚动取前几名

`any_value` 和 `arbitrary` 取帧内按窗口顺序遇到的第一个非空值。`min(x, n)` 和 `max(x, n)` 取帧内最小或最大的 n 项，重复值也占位置。

```sql
SELECT i, any_value(x) OVER w AS first_seen, max(x, n) OVER w AS top_n
FROM (VALUES (1,NULL,2),(2,7,1),(3,8,2),(4,9,2)) t(i,x,n)
WINDOW w AS (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
ORDER BY i;
```

`first_seen` 依次为 NULL、7、7、8，`top_n` 依次为 NULL、[7]、[8]、[9,8]。x 或 n 为 NULL 的行不参与计算，帧内没有有效行时返回 NULL。n 由帧内第一个有效行决定，每个新帧重新读取。第 3 行的帧从第 2 行开始，n 为 1，所以只有一项。第 4 行的帧从第 3 行开始，n 变为 2。帧用到的 n 小于 1 或大于 10000 时，查询报 `INVALID_FUNCTION_ARGUMENT`。

### 比较分组与逐行求和

第一句按组计算，得到 2、2、4。第二句对整个窗口内的 ID 去重，每行都得到 2。第三句用分组结果回连，最后两句比较按组和按行滑动的差别。

```sql
SELECT n,sum(n) OVER (ORDER BY n GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW)
FROM (VALUES 1,1,2) t(n) ORDER BY n;
SELECT id,count(DISTINCT id) OVER () FROM (VALUES 1,1,2) t(id) ORDER BY id;
WITH src(id) AS (VALUES 1,1,2), totals AS (SELECT count(DISTINCT id) AS c FROM src)
SELECT id,c FROM src CROSS JOIN totals ORDER BY id;
WITH src(n) AS (VALUES 1,1,2), grouped AS (
 SELECT n,sum(n) AS s FROM src GROUP BY n),
w AS (SELECT n,sum(s) OVER(ORDER BY n ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS v FROM grouped)
SELECT src.n,v FROM src JOIN w ON src.n=w.n ORDER BY src.n;
SELECT n,sum(n) OVER (ORDER BY n ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
FROM (VALUES 1,1,2) t(n) ORDER BY 1,2;
```

对于整个输入范围，单独求不同 ID 数再连回明细，三行都得到 2。按组滑动求和时，先把两个 1 汇成 2，下一组 2 加前组 2 得 4，连回得到 (1,2)、(1,2)、(2,4)。直接改成逐行窗口则是 (1,1)、(1,2)、(2,3)。该改写依赖分组键非空、每组汇总唯一且求和可分解。带分区时要保留分区键，不能把全局计数分发给各区。
