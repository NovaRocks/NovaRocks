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

### 多个字段一起去重

`count(DISTINCT …)` 只接受一个实参。需要按字段组合去重时，把它们写成一个 `ROW`。

```sql
SELECT count(DISTINCT ROW(customer, coupon)) AS combinations,
       count(DISTINCT ROW(customer, coupon))
           FILTER (WHERE customer IS NOT NULL AND coupon IS NOT NULL) AS complete,
       count(*) AS orders
FROM (VALUES (1, 1), (1, NULL), (NULL, NULL), (1, 1), (2, 1)) t(customer, coupon);
```

结果依次是 4、2、5。ROW 的字段为 NULL 时，ROW 本身不是 NULL，所以 `(1, NULL)` 和 `(NULL, NULL)` 各算一种组合。`complete` 只数字段齐全的组合。

其他接受多个实参的聚合按整行实参去重。`corr(DISTINCT y, x)` 中第一个实参相同、第二个不同的两行都参与计算。带 `FILTER` 时先筛选再去重。实参类型必须可以比较。

`FILTER` 只影响它所在的那次聚合，`orders` 仍数全部五行。把同样的条件写进 `WHERE`，`orders` 也会变成 3。

## 何时用近似去重

需要精确人数时用 `count(DISTINCT user_id)`。允许估算时可用 `approx_distinct(user_id)`，也可用 `approx_distinct(user_id, DOUBLE '0.01')` 指定标准误差。标准误差描述估计值的分布，单次结果可能超出这个比例。两种计数都忽略 NULL，空输入和全 NULL 输入都返回 0。

同一人可能出现在多个分组中。计算总人数时，请对全部输入重新去重。直接相加各组的计数会重复计算跨组出现的人。

方差、标准差、协方差和相关系数也可以在窗口内去重，参见[按观测对去重](window-frame.md#按观测对去重)。

继续阅读[极值、统计和有序聚合](statistics.md)，比较按键取值、列表聚合、样本方差和近似分位数。

## 为什么同一张报表差一分钱

每笔 1.005，各按两位入账就是 1.01，两笔合计 2.02。先按原值相加为 2.010，再按两位结算得到 2.01。先确定业务按笔还是按总额结算，再写 SQL。

```sql
WITH raw(g,s) AS (VALUES ('A','1.005'),('A','1.005'),('A','bad'),('A','1000'),('A',NULL),('B',NULL)),
x AS (SELECT g,s,try_cast(s AS DECIMAL(6,3)) a FROM raw)
SELECT g,count(*),count(s),count(a),count_if(s IS NOT NULL AND a IS NULL),
       sum(round(a,2)),round(sum(a),2),avg(a),avg(coalesce(a,DECIMAL '0.000'))
FROM x GROUP BY g ORDER BY g;
WITH x(a) AS (VALUES (DECIMAL '1.005'),(DECIMAL '1.005'))
SELECT sum(round(a,2)), round(sum(a),2), typeof(sum(round(a,2))),typeof(round(sum(a),2)) FROM x;
```

| 组 | 输入行 | 有文本 | 有效金额 | 非空但转换失败 | 逐笔舍入后求和 | 求和后舍入 | 只算有效行的均值 | 全部补零的均值 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A | 5 | 4 | 2 | 2 | 2.020 | 2.010 | 1.005 | 0.402 |
| B | 1 | 0 | 0 | 0 | NULL | NULL | NULL | 0 |

A 的 bad 和 1000 分别是非法文本和精度越界。再加一条原始 NULL，均值分母从 2 改成 5 才会得到 0.402。先核对 `count(*) = count(a) + 转换失败数 + 原文为空数`。保留异常原文，由业务决定是否补零。B 未收到任何金额，显示 0 会改变含义。

第二句只取两笔精确金额，两个和都是 decimal(38,3)，舍入改变数值，结果列仍保留三位。确定要按两位输出时再显式转到足够宽的 DECIMAL(p,2)，另查整数部分是否越界。对照[运算类型](../sql-language/operators.md#金额在哪一步丢了精度)。

## 分组函数逐项查阅

`GROUP BY` 每个现存的组输出一行。没有 GROUP BY 时，即使没有输入也输出一行汇总。`FILTER (WHERE condition)` 只让条件为 true 的行进入对应聚合，`DISTINCT` 在该聚合里去重。`ORDER BY` 放到支持排序的聚合内部控制元素顺序，外层排序只排汇总行。下面多列结果按 SELECT 列序列出。

### `count`

<!-- doc:function -->

`count() → bigint`、`count(T) → bigint`

`count(*)` 数所有行，指定表达式后只数值非空的行。空输入为 0。`count(DISTINCT x)` 只数不同的非空值。多个字段要写成 [`ROW(a, b)`](#多个字段一起去重)。

`SELECT count(*),count(x) FROM (VALUES 1,NULL) t(x)` 得到 `[2,1]`。

### `count_if`

<!-- doc:function -->

`count_if(boolean) → bigint`

只数布尔表达式为 true 的行，false 和 NULL 都不计入。`count_if(DISTINCT p)` 只看一组里有没有 true，有则为 1，否则为 0。要数满足条件的不同值，写 `count(DISTINCT x) FILTER (WHERE p)`。

`SELECT count_if(x>1) FROM (VALUES 1,2,NULL) t(x)` 得到 `1`。

### `sum`

<!-- doc:function -->

`sum(bigint) → bigint`、`sum(decimal(p,s)) → decimal(38,s)`、`sum(double) → double`、`sum(real) → real`

累加非空数值，空输入或全部为空返回 NULL。定点输入保留原小数位。BIGINT 每次相加、合并部分结果或从滑动帧撤回时都检查范围。即使最终的数学总和能表示，中间结果也可能越界。需要更宽的总和时，先转换输入，例如 `sum(CAST(x AS DECIMAL(38,0)))`。DECIMAL 在输出时检查 38 位精度，越界报错。

`SELECT sum(x) FILTER (WHERE x>1) FROM (VALUES 1,2,3) t(x)` 得到 `5`。

### `avg`

<!-- doc:function -->

`avg(bigint) → double`、`avg(decimal(p,s)) → decimal(p,s)`、`avg(double) → double`、`avg(real) → real`

分母按非空项计。没有有效值时返回 NULL。先用零替换 NULL 会改变分母。DECIMAL 均值保留输入精度和小数位，恰好在两值中间时向远离零的一侧舍入。以下两列分别得到 `1.01` 和 `1.0050`。

```sql
SELECT avg(DISTINCT x), avg(DISTINCT CAST(x AS DECIMAL(12,4)))
FROM (VALUES DECIMAL '1.00', DECIMAL '1.01', DECIMAL '1.01') t(x);
```

分组和[窗口](window-frame.md#滚动去重求和与均值)使用相同的输入与结果类型。原来依赖均值自动扩大小数位的查询需要在聚合前扩大输入标度，聚合后转换无法恢复已舍去的数字。需要 DOUBLE 结果时，可在聚合前将 REAL 转为 DOUBLE。更新已有视图或写入语句时，先用 `typeof` 核对结果列，再调整视图定义和目标列。

`SELECT avg(x) FROM (VALUES 1e0,3e0,NULL) t(x)` 得到 `2`。

### `min`

<!-- doc:function -->

`min(T) → T`、`min(T, bigint) → array(T)`

单参数取最小非空值。给定 1 到 10000 的整数 n，取最小的 n 项组成升序数组，结果可能少于 n 项。[窗口写法](window-frame.md#滚动取前几名)按每一行的帧重新取 n。

`SELECT element_at(min(x,2),2) FROM (VALUES 7,2,4) t(x)` 得到 `4`。

### `max`

<!-- doc:function -->

`max(T) → T`、`max(T, bigint) → array(T)`

单参数取最大非空值。给定 1 到 10000 的整数 n，取最大的 n 项，按降序排列，重复值也占位置。写成 `max(DISTINCT x, n)` 时，每个值在一组里只占一个位置，`min` 同理。

`SELECT element_at(max(x,2),2) FROM (VALUES 7,2,4) t(x)` 得到 `4`。

### `min_by`

<!-- doc:function -->

`min_by(V, K) → V`

先传要带回的值，再传比较键。取最小有效键对应的值。键为 NULL 时跳过该行，获胜行的值可以是 NULL。并列时若输入次序不确定，胜出行也可能不同。

`SELECT min_by(v,k) FROM (VALUES ('a',2),('b',1)) t(v,k)` 得到 `"b"`。

### `max_by`

<!-- doc:function -->

`max_by(V, K) → V`

返回最大有效键对应的值。窗口写法 `max_by(DISTINCT v,k)` 按[完整参数对](window-frame.md#同分时选择哪一行)去重。需要明确并列优先级时用 [稳定排序](window.md#每个地区只取一笔)。

`SELECT max_by(v,k) FROM (VALUES ('a',2),('b',1)) t(v,k)` 得到 `"a"`。

### `any_value`

<!-- doc:function -->

`any_value(T) → T`

取任意非空值，没有非空值时返回 NULL。只适合组内值相同或可接受任意值的场合。加上 DISTINCT 不改变含义，但实参类型须能判断相等。用作窗口函数时取[帧内第一个非空值](window-frame.md#滚动取前几名)。

`SELECT any_value(x) FROM (VALUES NULL,7) t(x)` 得到 `7`。

### `arbitrary`

<!-- doc:function -->

`arbitrary(T) → T`

`arbitrary` 是 [any_value](#any_value) 的另一个名字，分组、DISTINCT 和窗口写法的规则都相同。

`SELECT arbitrary(DISTINCT x) FROM (VALUES NULL,7,7) t(x)` 得到 `7`。

### `bool_and`

<!-- doc:function -->

`bool_and(boolean) → boolean`

忽略空值，全部有效值为真才得到 true，没有有效值返回 NULL。

`SELECT bool_and(x) FROM (VALUES true,NULL) t(x)` 得到 `true`。

### `every`

<!-- doc:function -->

`every(boolean) → boolean`

`every` 是 [bool_and](#bool_and) 的别名。两者在分组和窗口中都忽略 NULL。没有有效值时返回 NULL。

`SELECT every(DISTINCT x) OVER () FROM (VALUES true,true,NULL) t(x)` 的三行结果均为 `true`。

### `bool_or`

<!-- doc:function -->

`bool_or(boolean) → boolean`

忽略空值，有一个真即为 true，没有有效值返回 NULL。

`SELECT bool_or(x) FROM (VALUES false,NULL) t(x)` 得到 `false`。

### `bitwise_and_agg`

<!-- doc:function -->

`bitwise_and_agg(bigint) → bigint`

对非空整数逐位求与，某一位在全部有效值中都是 1 才保留。没有有效值时返回 NULL。

`SELECT bitwise_and_agg(x) FROM (VALUES 6,3,NULL) t(x)` 得到 `2`。

### `bitwise_or_agg`

<!-- doc:function -->

`bitwise_or_agg(bigint) → bigint`

对非空整数逐位求或，可用来合并一组标志位。没有有效值时返回 NULL。

`SELECT bitwise_or_agg(x) FROM (VALUES 6,3,NULL) t(x)` 得到 `7`。

### `bitwise_xor_agg`

<!-- doc:function -->

`bitwise_xor_agg(bigint) → bigint`

对非空整数逐位求异或。同一个值出现偶数次会互相抵消，要让每个值只参与一次，写 `bitwise_xor_agg(DISTINCT x)`。没有有效值时返回 NULL。

`SELECT bitwise_xor_agg(x),bitwise_xor_agg(DISTINCT x) FROM (VALUES 6,3,3) t(x)` 得到 `[6,5]`。

### `checksum`

<!-- doc:function -->

`checksum(T) → varbinary`

为一列值计算 8 字节校验和，结果与行的先后次序无关，适合快速比较两份数据。比较时让两侧的列类型一致。校验和不同说明数据不同，相同时仍可能有哈希冲突，不能当作逐行相等的证明。

NULL 也参与计算，全 NULL 的列有校验和。只有没有输入行时才返回 NULL。用 [to_hex](binary.md#to_hex) 转成便于阅读的文本。

```sql
SELECT to_hex(checksum(x)), checksum(x) = checksum(y),
       checksum(x) FILTER (WHERE false) IS NULL
FROM (VALUES (BIGINT '6', BIGINT '3'), (3, NULL), (NULL, 6)) t(x,y);
```

两列是同一组值的不同排列，第二列得到 `true`。最后一列没有输入行，得到 `true`。

### `reduce_agg`

<!-- doc:function -->

`reduce_agg(T, S, function(S,T,S), function(S,S,S)) → S`

第三个参数逐行更新状态，第四个参数合并两份部分状态。下面的查询计算平方和，结果为 `13`。

```sql
SELECT reduce_agg(x, 0, (s,v) -> s + v*v, (a,b) -> a+b)
FROM (VALUES 2, NULL, 3) t(x);
```

输入或初值为 NULL 的行会被跳过。每个分片从第一条有效行的初值开始。没有有效行时返回 NULL。分布式计算要求初值是合并的单位元，合并满足结合律和交换律，且分片分别更新后再合并与直接更新得到相同的值。调用内的 `ORDER BY` 不保证更新次序。需要按帧计算时，在 `OVER` 中指定顺序和帧。

状态可用整数、浮点数、布尔值、字符串、二进制值或精度不超过 18 的 DECIMAL 等类型。数组不能作为状态。回调仅通过形参读取本次输入与状态。请让回调返回非空结果，数值或布尔状态遇到 NULL 会立即失败，字符串和二进制状态在部分状态或结果写出时仍为 NULL 也会失败。

### `array_agg`

<!-- doc:function -->

`array_agg(T) → array(T)`

按聚合内排序收集，包括空元素。全 NULL 组会形成含空项的数组，没有输入行才返回 NULL。

`SELECT array_join(array_agg(x ORDER BY i),',','?') FROM (VALUES (2,7),(1,NULL)) t(i,x)` 得到 `"?,7"`。

### `map_agg`

<!-- doc:function -->

`map_agg(K, V) → map(K,V)`

第一项为键，第二项为值。传入非空唯一键，重复时先在子查询里按业务规则合并。按键核对结果。

`SELECT element_at(map_agg(k,v),'a') FROM (VALUES ('a',1),('b',2)) t(k,v)` 得到 `1`。

### `multimap_agg`

<!-- doc:function -->

`multimap_agg(K, V) → map(K,array(V))`

按键收集全部值，同一个键可以出现多次。键为 NULL 的行会被跳过，值为 NULL 时保留为数组元素。需要固定数组内的次序时，在调用内写 `ORDER BY`。没有有效键时返回 NULL。

`SELECT element_at(multimap_agg(k,v ORDER BY v),'a') FROM (VALUES ('a',2),('b',5),('a',1)) t(k,v)` 得到 `[1,2]`。

### `map_union`

<!-- doc:function -->

`map_union(map(K,V)) → map(K,V)`

把多行 MAP 合成一个。同一个键出现在多行时，保留其中任意一行的值，不会相加。需要按键汇总时，先[展开条目](collections.md#按位置展开和保留空订单)再分组。值为 NULL 的键会保留。输入全为 NULL 或空 MAP 时返回 NULL。

`SELECT element_at(map_union(m),'b') FROM (VALUES MAP(ARRAY['a'],ARRAY[1]),MAP(ARRAY['b'],ARRAY[2])) t(m)` 得到 `2`。

### `histogram`

<!-- doc:function -->

`histogram(T) → map(T,bigint)`

统计每个非空值出现的次数，以值为键、次数为值。没有有效值时返回 NULL。每个不同的值都占一项，不同值很多时改用 `GROUP BY`，或用 [approx_most_frequent](statistics.md#approx_most_frequent) 估算高频项。

`SELECT element_at(histogram(x),'a') FROM (VALUES 'a','b','a',NULL) t(x)` 得到 `2`。

### `listagg`

<!-- doc:function -->

`listagg(varchar, varchar, boolean, varchar, boolean) → varchar`

按 WITHIN GROUP 指定的顺序拼接非空字符串。声明的附加参数对应溢出处理、填充文字和是否带计数，SQL 使用专门语法，通常只需指定值和分隔符。

`SELECT listagg(x,',') WITHIN GROUP (ORDER BY i) FROM (VALUES ('a',2),('b',1)) t(x,i)` 得到 `"b,a"`。

比较[日汇总与窗口排名](window-frame.md#同一天的订单为何累计值相同)，检查 FILTER 与 WHERE 改变了哪些行。
