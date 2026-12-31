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

# 子查询、集合运算与多级汇总

[语句索引](README.md) · [SELECT 基础](select.md) · [JOIN](join.md) · [窗口函数](../functions/window.md)

下面的例子使用临时命名的查询和 `VALUES`，无需建表。`WITH` 中的名字只在本条语句内有效。需要反复引用同一份已保存的数据时，可以[写入新表](views.md)。

## 取一个值，或判断一行是否存在

```sql
WITH t(x) AS (VALUES 1, 3, 5)
SELECT x FROM t WHERE x > (SELECT avg(x) FROM t);
```

内层算出平均值 3，只有 5 大于它。把子查询当作标量时，查询只应返回一列、至多一行。下面的反例返回两行，执行时报 `GENERIC_USER_ERROR`。如果要找最大值，明确使用 `max(x)`。没有排序就截取第一行无法保证选中目标值。

```sql
SELECT (SELECT x FROM (VALUES 1, 2) t(x));
```

```sql
WITH orders(id) AS (VALUES 1, 2, 3),
     blocked(id) AS (VALUES 2, NULL)
SELECT id
FROM orders o
WHERE NOT EXISTS (SELECT 1 FROM blocked b WHERE b.id = o.id)
ORDER BY id;
```

名单中的 2 排除了订单 2，NULL 匹配不到任何订单，剩下 1 和 3。这里的子查询引用了外层的 `o.id`。对比 [NOT IN 的空值行为](../sql-language/predicates.md)。如果外层键也可能为空，先决定是否要在外层加 `o.id IS NOT NULL`。

## 求交集与差集

```sql
VALUES 1, 1, 2, 3 INTERSECT VALUES 1, 1, 4;
VALUES 1, 1, 2, 3 EXCEPT VALUES 1, 1, 4 ORDER BY 1;
```

第一条只返回一次 1。第二条返回左侧独有的 2、3，交换两侧会得到 4。按位置对齐两边的列，列数必须一致，类型需要能统一。合并并保留重复行用 [UNION ALL](select.md#去重与合并)。

需要按重复次数计算时加上 ALL。

```sql
VALUES 1, 1, 2, 3 INTERSECT ALL VALUES 1, 1, 4;
VALUES 1, 1, 1, 2 EXCEPT ALL VALUES 1, 1, 4 ORDER BY 1;
```

同一个值在两侧各出现几次，`INTERSECT ALL` 就取较小的次数，第一条返回两行 1。`EXCEPT ALL` 从左侧次数中减去右侧次数，不足时为零，第二条返回 1 和 2。

## 按商品、地区和全表汇总

```sql
WITH t(region, item, n) AS (
  VALUES ('A','x',2), ('A','y',3), ('B','x',4)
)
SELECT region, item, sum(n) AS units, grouping(region, item) AS level_id
FROM t
GROUP BY ROLLUP(region, item)
ORDER BY region NULLS LAST, item NULLS LAST;
```

| region | item | units | level_id |
|---|---|---:|---:|
| A | x | 2 | 0 |
| A | y | 3 | 0 |
| A | NULL | 5 | 1 |
| B | x | 4 | 0 |
| B | NULL | 4 | 1 |
| NULL | NULL | 9 | 3 |

`grouping` 的最低位对应最后一个参数。省略 item 时该位为 1，再省略 region 时两位都是 1。源数据里有空值时仍可据此识别小计。对这个结果直接再做求和会算三遍，同一笔销量分别进入了明细、小计和总计。

| 需要的汇总层级 | 写法 |
|---|---|
| 地区和商品、地区、总计 | `ROLLUP(region, item)` |
| 上面三层再加跨地区的商品合计 | `CUBE(region, item)` |
| 只要两个独立的小计和总计 | `GROUPING SETS ((region), (item), ())` |
| 每个地区内的明细和小计，不要总计 | `region, ROLLUP(item)` |

GROUP BY 可以并列写多个元素，结果取各元素分组集合的所有组合。`GROUP BY region, ROLLUP(item)` 相当于 `GROUPING SETS ((region, item), (region))`。组合后相同的集合各自输出一份，上例再写一个 `ROLLUP(item)` 时明细会出现三次。只要一份时写 `GROUP BY DISTINCT`，它按集合包含的列去重，不会合并真实的重复数据。

空集合 `()` 汇总全部输入，没有输入行时仍返回一行，其中 `count` 为 0，`sum` 为 NULL。写几个空集合就有几行。

ROLLUP、CUBE 和 GROUPING SETS 里只能写列名，表达式先放进派生表，否则报 `INVALID_COLUMN_REFERENCE`。并列的普通元素可以写表达式和序号。一条 GROUP BY 最多组合出 2048 个集合，超过时报 `TOO_MANY_GROUPING_SETS`。数量按书写的内容计算，DISTINCT 去重之前就检查。

## 把取值转成列

`PIVOT` 把一列中的几个取值各变成一列。下面按地区汇总，x、y 两种商品各占一列。

```sql
SELECT *
FROM (VALUES ('A','x',2), ('A','y',3), ('B','x',4)) AS t(region, item, n)
PIVOT (sum(n) FOR item IN ('x' AS x, 'y' AS y) GROUP BY region)
ORDER BY region;
```

| REGION | X | Y |
|---|---:|---:|
| A | 2 | 3 |
| B | 4 | NULL |

B 没有 y 商品，`sum` 得 NULL，换成 `count(*)` 则得 0。结果只包含分组键和取值列，输入中的其他列不会自动成为分组键。省略 GROUP BY 时总是返回一行。

- 取值要在 IN 中逐个写出，可以用算式或 `?` 参数，不能读列、包含子查询或调用 `random()` 这类函数，否则返回 `EXPRESSION_NOT_CONSTANT`。没有列出的取值不出现在结果中。
- 取值为 NULL 的列总是空的，因为 `item = NULL` 不成立。要统计 NULL，先用 `coalesce` 换成普通值。
- 列名优先用取值的别名，未加引号的别名显示为大写。没有别名时用取值的文本，`'x'` 的列名包含引号，引用时写 `"'x'"`。聚合有别名时接在后面，例如 `sum(n) AS total` 得到 `X_TOTAL`。
- GROUP BY 可以写列或表达式，不能写序号。含算式的键没有列名，可以在 PIVOT 后写 `AS p(列名, ...)` 命名。
- 聚合处可以写算式，例如 `sum(n) - max(n)`。每个聚合可带自己的 FILTER，参数、FILTER 和内部排序可含子查询，每行只算一次。子查询写在聚合之外时返回 `NOT_SUPPORTED`，相关的 EXISTS 目前也不支持。

透视多列时，FOR 写成元组，每个取值也写成同样长度的元组。写多个聚合时每个都要有别名。结果先按取值、再按聚合排列。

```sql
SELECT *
FROM (VALUES ('A','N',1,5), ('A','N',1,-2), ('B','S',1,7)) AS t(shop, region, month, v)
PIVOT (
    sum(v) AS total,
    count(*) FILTER (WHERE v > 0) AS positive
    FOR (region, month) IN (('N', 1) AS n, ('S', 1) AS s)
    GROUP BY ROLLUP(shop)
)
ORDER BY shop;
```

| SHOP | N_TOTAL | N_POSITIVE | S_TOTAL | S_POSITIVE |
|---|---:|---:|---:|---:|
| A | 3 | 1 | NULL | 0 |
| B | NULL | 0 | 7 | 1 |
| NULL | 3 | 1 | 7 | 1 |

元组没有别名时，列名用下划线连接各取值的文本，例如 `'N'_1`。GROUP BY 可以用 GROUPING SETS、ROLLUP 和 CUBE，不能用 AUTO。同一列写在几个集合中就输出几列，按名引用会有歧义，可用 `AS p(列名, ...)` 区分。

## 按先后顺序找出几行

`MATCH_RECOGNIZE` 在按顺序排好的行里找出符合模式的连续几行，每找到一处默认返回一行。下面找出每个用户看过商品后紧接着购买的记录。

```sql
SELECT *
FROM (VALUES (1,1,'view'), (1,2,'view'), (1,3,'buy'), (2,1,'buy')) AS t(uid, seq, act)
MATCH_RECOGNIZE (
    PARTITION BY uid
    ORDER BY seq
    MEASURES V.seq AS viewed, B.seq AS bought
    PATTERN (V B)
    DEFINE V AS act = 'view', B AS act = 'buy'
);
```

| uid | viewed | bought |
|---:|---:|---:|
| 1 | 2 | 3 |

用户 1 的第 1 行也是浏览，但它的下一行不是购买，于是从第 2 行重新开始。用户 2 没有浏览，不返回行。

- `PARTITION BY` 和 `ORDER BY` 只能写输入列。省略 PARTITION BY 时全部输入是一个分区，由一个实例处理。省略 ORDER BY 时相邻关系不确定。
- `PATTERN` 依次写出变量，同一个变量可以出现多次，写法见下表。没有在 `DEFINE` 中定义的变量匹配任意一行。
- 条件里的 `V.seq` 是最近归给 V 的那一行，还没有时为 NULL。不带变量的 `seq` 是正在判断的行。条件为 NULL 按不成立处理，条件报错则整条查询报错。
- `MEASURES` 可以写算式，每项都要用 AS 命名。不带变量的列取匹配的最后一行。
- 每个匹配返回一行时，结果先是分区列，再是度量，至少要有一列。输入中的其他列不会输出。
- 匹配到的行默认不再参与下一次匹配，下一次从匹配的后一行开始。`AFTER MATCH SKIP` 可以改变起点。
- 输入的列名不能重复。整个结果可以在右括号后写 `AS m(列名, ...)` 命名，外层的 WHERE 只筛选匹配的结果，不影响哪些行相邻。

| 写法 | 匹配什么 |
|---|---|
| `A B` | 先 A 后 B |
| `A \| B` | A 或 B，先试写在前面的 |
| `PERMUTE(A, B)` | A 和 B 以任意次序各出现一次，靠前的次序优先 |
| `A*`、`A+`、`A?` | 重复零次以上、一次以上、零或一次 |
| `A{3}`、`A{2,}`、`A{,4}`、`A{2,4}` | 重复指定的次数 |
| `^`、`$` | 分区的开头、结尾 |
| `()` | 不占任何行 |
| `{- A -}` | 照常匹配，逐行输出时不返回这些行 |

量词默认尽量多取，在后面加 `?` 则尽量少取，例如 `A+?`。同一个起点有多种匹配时，返回按这些优先次序最先成立的一种，不一定最长。模式可以不占任何行就成立，例如 `A?` 遇到不符合 A 的行，这时返回一行，度量中的列都是 NULL，下一次从后一行开始。

`SUBSET U = (A, B)` 给几个变量起一个共同的名字，`U.seq` 是最近归给 A 或 B 的那一行。

| 选项 | 下一次从哪里开始 |
|---|---|
| `AFTER MATCH SKIP PAST LAST ROW` | 匹配的后一行，默认 |
| `AFTER MATCH SKIP TO NEXT ROW` | 本次起点的后一行，匹配之间可以重叠 |
| `AFTER MATCH SKIP TO FIRST A` | 匹配中的第一个 A |
| `AFTER MATCH SKIP TO LAST A` 或 `TO A` | 匹配中的最后一个 A |

后两种的目标如果是匹配的第一行，或者匹配中没有这个变量，查询报错。

`ALL ROWS PER MATCH` 返回匹配中的每一行。下面沿用前面的数据，写出每行属于哪次匹配、归给哪个变量。

```sql
SELECT uid, seq, n, name, act
FROM (VALUES (1,1,'view'), (1,2,'view'), (1,3,'buy'), (2,1,'buy')) AS t(uid, seq, act)
MATCH_RECOGNIZE (
    PARTITION BY uid
    ORDER BY seq
    MEASURES MATCH_NUMBER() AS n, CLASSIFIER() AS name
    ALL ROWS PER MATCH WITH UNMATCHED ROWS
    PATTERN (V B)
    DEFINE V AS act = 'view', B AS act = 'buy'
);
```

| uid | seq | n | name | act |
|---:|---:|---:|---|---|
| 1 | 1 | NULL | NULL | view |
| 1 | 2 | 1 | V | view |
| 1 | 3 | 1 | B | buy |
| 2 | 1 | NULL | NULL | buy |

- `MATCH_NUMBER()` 是匹配在分区内的序号，从 1 开始。`CLASSIFIER()` 是当前行归给的变量名，`CLASSIFIER(A)` 取最近归给 A 的那一行，参数也可以是 `SUBSET` 的名字。没有加引号的变量名显示为大写。两个函数在条件里也能用。
- 逐行输出时，度量只看得到匹配开头到当前行。结果依次是分区列、排序列、度量和输入中的其他列。
- `ALL ROWS PER MATCH` 与 `SHOW EMPTY MATCHES` 相同，不占行的匹配返回它所在的那一行。`OMIT EMPTY MATCHES` 省去这些行，匹配序号仍然占用。
- `WITH UNMATCHED ROWS` 还返回没有被任何匹配占用的行，它们的度量全部是 NULL。这时模式里不能写 `{- -}`。
- 匹配重叠时，同一行会随每次匹配各返回一次。

条件和度量还可以读匹配中指定的行，或对它们聚合。下面在每一行显示前一行的值、到当前行为止的合计，以及整个匹配的合计。

```sql
SELECT seq, prev_v, subtotal, total
FROM (VALUES (1,10), (2,20), (3,30)) AS t(seq, v)
MATCH_RECOGNIZE (
    ORDER BY seq
    MEASURES PREV(v) AS prev_v, RUNNING sum(v) AS subtotal, FINAL sum(v) AS total
    ALL ROWS PER MATCH
    PATTERN (A B+)
    DEFINE B AS v > PREV(v)
);
```

| seq | prev_v | subtotal | total |
|---:|---:|---:|---:|
| 1 | NULL | 10 | 60 |
| 2 | 10 | 30 | 60 |
| 3 | 20 | 60 | 60 |

| 写法 | 读哪一行 |
|---|---|
| `FIRST(A.v)`、`FIRST(A.v, n)` | 最早归给 A 的行，或再往后数 n 个 A |
| `LAST(A.v)`、`LAST(A.v, n)` | 最近归给 A 的行，或再往前数 n 个 A |
| `PREV(v)`、`PREV(v, n)` | 当前行之前第 1 或第 n 行，可以在匹配之外，但不出分区 |
| `NEXT(v)`、`NEXT(v, n)` | 当前行之后第 1 或第 n 行，范围同上 |
| `PREV(FIRST(A.v))` | 先选出 A 的行，再从那里移动 |

- 偏移只能是非负整数字面量。选不到行时结果是 NULL。
- `RUNNING` 看匹配开头到当前行，是默认写法。`FINAL` 看整个匹配，只能写在度量里。两者只能修饰 `FIRST`、`LAST` 和聚合。
- `sum(A.v)` 只取归给 A 的行，不带变量则取全部行，`count(A.*)` 数归给 A 的行。条件里的聚合包含正在判断的这一行。
- 一个导航或聚合的参数只能用同一个变量。聚合和导航不能互相嵌套，聚合也不能带 `DISTINCT`、`ORDER BY` 或 `FILTER`。
- 可以使用不引用外层列的子查询，它按输入行计算。`IN (SELECT ...)` 的左侧不能出现导航、带变量的列、`CLASSIFIER` 或 `MATCH_NUMBER`。

条件和度量里不能使用 `TRY` 和 lambda，列不能带表名。物化视图的定义不能使用 `MATCH_RECOGNIZE`。窗口的 `OVER (... PATTERN ...)` 写法返回 `NOT_SUPPORTED`。

## 让分组键跟随输出列

```sql
SELECT region, item, sum(n) AS units
FROM (VALUES ('A','x',2), ('A','x',3), ('B','x',4)) t(region, item, n)
GROUP BY AUTO
ORDER BY region;
```

`GROUP BY AUTO` 把每个不含聚合调用的输出表达式当作分组键，这里等同于 `GROUP BY region, item`，返回 A 的 5 和 B 的 4。所有输出都含聚合时按全表汇总，空表也返回一行。

判断以整个输出表达式为准。`SELECT a, a + sum(b)` 可以执行，因为 a 自己也是输出。只写 `SELECT a + sum(b)` 时没有以 a 分组，会报 `EXPRESSION_NOT_AGGREGATE`。HAVING 和 ORDER BY 也只能引用这些分组键或聚合。需要按未输出的列分组时，写明普通 GROUP BY。

输出中的常量和 `*` 展开的列都会成为分组键。`random()` 这类函数每写一次就是一个独立的键。含子查询的非聚合输出也会成为分组键，按序号引用时复用同一项。AUTO 与其他分组元素一起写时返回 `NOT_SUPPORTED`。

## 控制递归与分页

```sql
WITH RECURSIVE t(n) AS (
  VALUES 1
  UNION ALL
  SELECT n + 1 FROM t WHERE n < 3
)
SELECT n FROM t ORDER BY n;
```

起始行是 1，接着产生 2、3，条件不再满足时停止。`t(n)` 中的列名不能省略，否则返回 `MISSING_COLUMN_ALIASES`。明确写出起点和终止条件。展开深度受[会话属性](../configuration/session.md) `max_recursion_depth` 限制，避免用不受约束的递归生成序列。

```sql
SELECT * FROM (VALUES 1, 2, 3) t(x)
ORDER BY x OFFSET 1 LIMIT 1;
```

跳过第一行，得到 2。也可以写成 `OFFSET 1 ROW FETCH NEXT 1 ROW ONLY`，FIRST 与 NEXT、ROW 与 ROWS 可以互换，不写数量时取一行。`LIMIT 0` 返回空结果，`FETCH FIRST 0 ROWS ONLY` 会报 `NUMERIC_VALUE_OUT_OF_RANGE`。对真实表用唯一键补全排序，并考虑翻页期间的写入。

把 ONLY 换成 `WITH TIES`，会多返回与最后一行并列的所有行。

```sql
SELECT score, tier
FROM (VALUES (9,1), (9,1), (9,1), (9,2), (8,1)) AS t(score, tier)
ORDER BY score DESC, tier
OFFSET 1 ROW FETCH NEXT 1 ROW WITH TIES;
```

跳过一行 (9,1)，返回剩下的两行 (9,1)。是否并列要看全部排序键，所以 (9,2) 不返回，已经跳过的行也不会补回。同一层查询必须有 ORDER BY，否则返回 `MISSING_ORDER_BY`。并列的行很多时，结果可能远多于指定的数量。

只想看一部分数据而不关心是哪些行时，可以[随机抽取一部分行](select.md#随机抽取一部分行)。

## 集合运算的规则

两侧按列的位置对应，列数相同，对应位置必须能共同定型。第一项决定结果列名。`UNION ALL` 保留重复，`UNION` 合并后去重。`INTERSECT` 留下两侧共有的值，`EXCEPT` 保留只在左侧出现的值，两者默认去重，加 ALL 后[按重复次数计算](#求交集与差集)。ALL 返回的是左侧原来的行。带时区的时间表示同一时刻但时区不同，或浮点零的符号不同时，各行保持自己的写法。只返回其中一部分时，不保证选中哪几行。要按列名对应，写 [CORRESPONDING](#按列名对应)。

```sql
SELECT 42 AS v UNION ALL SELECT 43 INTERSECT SELECT 43 ORDER BY 1;
```

INTERSECT 结合得更紧，结果是 42 和 43 两行。需要改变组合时使用括号。去重时重复 NULL 归为一项，详见 [VALUES 的空值例子](values.md)。

### 按列名对应

```sql
SELECT 1 AS a, 2 AS b
UNION CORRESPONDING
SELECT 3 AS b, 4 AS a
ORDER BY a;
```

结果是 (1,2) 和 (4,3)。`CORRESPONDING` 写在 `UNION`、`INTERSECT`、`EXCEPT` 及其 ALL 形式之后，只保留两侧都有的列，按左侧的次序和写法输出，比较列名时不区分大小写。只有一侧有的列不参与去重和比较。连续写多个集合运算时，它只作用于自己这一次。

| 情况 | 错误 |
|---|---|
| 两侧没有相同的列名 | `MISMATCHED_COLUMN_ALIASES` |
| 任一侧有重名的列，即使另一侧没有这个名字 | `AMBIGUOUS_NAME` |
| 任一侧有没命名的列 | `MISSING_COLUMN_NAME` |
| 用 `CORRESPONDING BY (列名)` 指定列 | `NOT_SUPPORTED` |

递归 WITH 的定义经 `CORRESPONDING` 引用自己时返回 `NOT_SUPPORTED`。Trino 接受这种写法，但忽略 `CORRESPONDING`，仍按位置对应。物化视图的定义可以使用 `CORRESPONDING`，每次刷新都全量计算。
