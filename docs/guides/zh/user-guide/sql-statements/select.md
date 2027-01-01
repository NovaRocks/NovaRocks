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

## 语法与适用范围

```text
[ WITH SESSION property = expression [, ...] ]
[ WITH [ RECURSIVE ] name [(column, ...)] AS (query) [, ...] ]
SELECT [ ALL | DISTINCT ] item [, ...]
[ FROM relation [, ...] ]
[ WHERE condition ]
[ GROUP BY grouping_element [, ...] ]
[ HAVING condition ]
[ { UNION | INTERSECT | EXCEPT } [ALL | DISTINCT] query ... ]
[ ORDER BY key [ASC | DESC] [NULLS FIRST | NULLS LAST] [, ...] ]
[ OFFSET n [ROW | ROWS] ]
[ LIMIT n | LIMIT ALL ]
```

方括号表示可省略部分，竖线分隔备选写法。一个查询也能从 [VALUES](values.md)、[TABLE](table.md) 或括号内的查询开始。下面依次说明子句的逻辑含义。计划中的扫描和过滤可能在更早的位置执行。

### WITH 和输入范围

- `WITH SESSION enable_dynamic_filtering=false SELECT 1` 只给本条查询指定会话值。跨语句修改用 [SET SESSION](metadata.md)。
- WITH 关系只在当前查询内有名字。列别名按输出位置对应，可引用前面已定义的关系。不要假定多次引用只执行一次。写了 RECURSIVE 时，列表中的每个关系都必须写出列名，不递归的也一样，否则返回 `MISSING_COLUMN_ALIASES`。递归关系还需要起始项和终止条件，见[递归与分页](query-forms.md#控制递归与分页)。
- FROM 可接表、带别名的子查询、多个关系、[连接与展开](join.md)和[表函数](../functions/table.md)。逗号分隔的多个输入会产生组合。直接生成整数行可写 `FROM TABLE(sequence(stop => 3))`。访问历史数据时在[表引用上指定快照](../connectors/iceberg/time-travel.md)。按行抽样见[随机抽取一部分行](#随机抽取一部分行)。

### 随机抽取一部分行

在关系后写 `TABLESAMPLE BERNOULLI (p)`，每一行各自以 p% 的概率留下，其余列、类型和名字都不变。下面的比例是 100，两行都保留。

```sql
SELECT count(*) FROM (VALUES 7, 7) AS t(x) TABLESAMPLE BERNOULLI (100);
```

- 改成 50 时可能返回 0、1 或 2。内容相同的行也分别决定，每次执行的结果可以不同，返回的行数不固定。
- 比例是 0 到 100 的常量，可以写算式或用 `?` 传参，不能读列或包含子查询。读列返回 `EXPRESSION_NOT_CONSTANT`，NULL 返回 `INVALID_ARGUMENTS`，超出范围返回 `NUMERIC_VALUE_OUT_OF_RANGE`。
- 抽样只作用于紧挨着它的关系。写在 JOIN 的一个输入后面，留下的行仍保留全部匹配。要对连接结果抽样，先给 JOIN 加括号。
- 别名写在 TABLESAMPLE 前面，例如 `orders AS o TABLESAMPLE BERNOULLI (10)`。
- BERNOULLI 不减少读取量，每一行仍会读出来再决定。
- 在 WITH 里抽样并多次引用时，各处看到同一批行。Trino 会按引用各抽一次。需要各自独立的样本时，把 TABLESAMPLE 写在每个引用后面。

表很大、又不要求逐行随机时，改用 `TABLESAMPLE SYSTEM (p)`。它按数据段决定，一段是读表时切出的一个文件或文件中的一段范围，留下就读全段，舍弃就不读。

```sql
SELECT count(*) FROM lakehouse.sales.orders TABLESAMPLE SYSTEM (10);
```

- 同一段里的行一起留下或一起消失，返回的行数可能离 10% 很远。表只有一个小文件时，结果要么是整张表，要么为空。
- 比例大于 0 且小于 100 时，只能用在一张基表上，中间可以有筛选、投影或另一层抽样。用在 JOIN、聚合、DISTINCT、LIMIT、VALUES、WITH 引用或元数据表上返回 `NOT_SUPPORTED`，改用 BERNOULLI，或把 SYSTEM 写到里面的表上。Trino 遇到这类关系时可能不抽样就返回全部行。
- EXPLAIN 在对应的 SCAN 下显示 `sample: SYSTEM (10) percent`。

### 按名称排除输入列

在 FROM 中使用 `TABLE(exclude_columns(...))` 可以去掉指定列，保留其余列的顺序、类型和全部输入行。下面的查询去掉 `note`，返回两行相同的 `(1, 100)`，列名为 `id` 和 `amount`。

```sql
WITH sales(id, note, amount) AS (VALUES (1, 'first', 100), (1, 'second', 100))
SELECT *
FROM TABLE(exclude_columns(TABLE(sales), DESCRIPTOR(note)));
```

也可以直接传入子查询。两个参数都按名传递时可以换序。

```sql
SELECT *
FROM TABLE(system.builtin.exclude_columns(
    columns => DESCRIPTOR(note),
    input => TABLE(SELECT 1 AS id, 'first' AS note, 100 AS amount)));
```

`DESCRIPTOR` 只写可见列名，不写类型。输入带列别名时使用别名。匹配忽略大小写，所有同名列都会排除。列名不存在或全部列都被排除时返回 `INVALID_FUNCTION_ARGUMENT`。匿名列可以先用 `TABLE(SELECT 1, 2) AS t(a, b)` 命名。

表函数的外层关系别名不能与输入关系同名。给结果列重新命名时，`SELECT *` 会将未加引号的别名显示为大写。例如在结果后写 `AS s("Id", amount)`，星号展开后的列名为 `Id` 和 `AMOUNT`。

### 把 ROW 展开成列

```sql
SELECT (ROW(1, 'Alice')).* AS (id, name);
```

一行结果有两列，`ID` 是 INTEGER，值为 1，`NAME` 是 VARCHAR(5)，值为 Alice。展开项的别名按位置对应，数量必须和字段数一致。未加引号的别名转为大写，`AS ("id", "Name")` 则保留大小写。省略别名时沿用声明的字段名。匿名字段显示为 `_col0` 等标签，外层需要按名引用时请在内层指定别名。

```sql
WITH profiles(seq, profile) AS (
    VALUES
        (1, CAST(ROW(1, 'Alice') AS ROW(uid INTEGER, label VARCHAR(5)))),
        (2, CAST(NULL AS ROW(uid INTEGER, label VARCHAR(5)))),
        (3, CAST(ROW(3, NULL) AS ROW(uid INTEGER, label VARCHAR(5))))
)
SELECT p.seq, p.profile.* AS (id, name), p.profile IS NULL AS missing
FROM profiles p
ORDER BY 1;
```

| seq | ID | NAME | missing |
|---:|---:|---|---|
| 1 | 1 | Alice | false |
| 2 | NULL | NULL | true |
| 3 | 3 | NULL | false |

`p.*` 给出关系 p 的可见列，`p.profile.*` 只拆开画像的第一层。嵌套 ROW 仍占一列。引用 ROW 列时写上表名或关系别名，单独的 `profile.*` 会查找名为 profile 的关系。开启[隐藏不可访问列](../configuration/session-usage.md#隐藏不可访问列)后，显式读取画像仍须有权读取整列。

ORDER BY 和 GROUP BY 的序号从展开后的第一列开始数。分组时还要检查原表达式，例如 `SELECT p.profile.*, count(*) FROM profiles p GROUP BY p.profile` 按整个画像分组。把分组键改为两个字段的位置不能代替整个画像。

标量子查询有多列时，可以直接写 `SELECT (SELECT 1 AS a, 2 AS b).*`。没有匹配行时，`(SELECT 1, 2 WHERE false) IS NULL` 返回 false，两个字段都为空。单列 ROW 的 `(SELECT ROW(1, 2) WHERE false) IS NULL` 返回 true。标量子查询返回多行时，读取其中一个字段也会报 `SUBQUERY_MULTIPLE_ROWS`。

### 输出列、分组与窗口

`*` 展开当前范围的列，`t.*` 限定来源，也可以写 `expression AS name`。省略 FROM 能计算一行常量。默认 ALL 保留重复行，DISTINCT 比较完整的输出行。WHERE 在分组之前筛行。分组后的普通输出列必须来自分组键或聚合。HAVING 用于筛选组。输出别名不能用在同一层的其他输出项、WHERE、GROUP BY 或 HAVING 中，否则返回 `COLUMN_NOT_FOUND`。需要引用时重写表达式，GROUP BY 也可以写输出位置，或者先用子查询命名。要同时得到明细分组和小计，参见[多级汇总](query-forms.md#按商品地区和全表汇总)。

窗口在分组后的输入上工作，保留当前行数。把 PARTITION BY、窗口内的 ORDER BY 和帧写在 OVER 括号里，或用 [WINDOW 子句](../functions/window.md#nth_value) 定义命名窗口。`OVER w` 使用完整定义。`OVER (w ...)` 只能引用没有显式帧的定义，不能再指定 PARTITION BY，也不能重复指定 ORDER BY。窗口内排序不承诺最终展示顺序。按排名筛选时把带窗口的查询放到子查询里，外层用 WHERE。

```sql
SELECT x,count(*) FROM (VALUES 1,2,2) t(x) GROUP BY 1 HAVING count(*)>1 ORDER BY x;
SELECT x, sum(x) OVER (ORDER BY x ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
FROM (VALUES 2,1) t(x) ORDER BY x;
```

第一条按第一个输出项分组，只有 2 出现两次，返回 (2,2)。第二条返回 (1,1)、(2,3)。分组和窗口改变行数的方式不同，更多例子见[窗口帧](../functions/window-frame.md)。

### ORDER BY、OFFSET 和 LIMIT

可以按可排序表达式、输出名或从 1 开始的输出位置排序。排序键里的名字先找输出列，再找输入列。几个输出列同名时（不分大小写），引用这个名字返回 `AMBIGUOUS_NAME`，例如 `SELECT *, x FROM t ORDER BY x`。可以改用 `t.x` 读取输入列，按位置排序，或给输出列起不同的别名。聚合在排序前已经算完，参数不能引用输出列。例如输出 `sum(v) AS v` 时，`ORDER BY sum(v)` 会返回 `COLUMN_NOT_FOUND`，改写成 `ORDER BY v`、`ORDER BY 2` 或 `ORDER BY sum(t.v)`。输出 `k` 时，`ORDER BY grouping(k)` 也会被拒绝，返回 `INVALID_ARGUMENTS`。使用 SELECT DISTINCT 时，排序键必须是某个输出项，否则返回 `EXPRESSION_NOT_IN_DISTINCT`。多个排序键按书写顺序比较。在最后一个键并列时，哪行先出现没有保证。升序和降序都默认使用 `NULLS LAST`。需要空值排在最前时指定 `NULLS FIRST`。OFFSET 跳过指定数量的行，LIMIT 再限制输出。LIMIT ALL 不截断。`FETCH FIRST n ROWS ONLY` 与 LIMIT 作用相同，不写数量时取一行，数量小于 1 时返回 `NUMERIC_VALUE_OUT_OF_RANGE`。写成 `WITH TIES` 时，与最后一行全部排序键都相等的行也会返回，例子见[控制递归与分页](query-forms.md#控制递归与分页)。集合运算最后的排序和取行作用于整个结果，局部取行用括号明确范围。

只有语句最外层的 `ORDER BY` 决定返回次序。下面几处的排序没有读者能观察到，默认不执行。

| 位置 | 例子 |
|---|---|
| 子查询和 CTE | `SELECT id FROM (SELECT id FROM t ORDER BY id) s` |
| 整条放在括号里的查询 | `(SELECT id FROM t ORDER BY id)` |
| 写入的源查询 | `INSERT INTO target SELECT id FROM t ORDER BY id`，`CREATE TABLE … AS` 相同 |

同一层写了 `LIMIT`、`OFFSET` 或 `FETCH` 时，排序决定取哪些行，照常执行。视图定义最外层的排序也会执行，但读取视图的查询仍要自己写 `ORDER BY` 才能保证次序。需要顺序时，把它写在使用顺序的地方。

```sql
SELECT array_agg(id ORDER BY id) AS ids FROM (VALUES 3,1,2) t(id);
SELECT id, row_number() OVER (ORDER BY id) AS n FROM (VALUES 3,1,2) t(id) ORDER BY id;
```

第一条返回 `[1, 2, 3]`，第二条返回 (1,1)、(2,2)、(3,3)。旧 SQL 暂时改不了时，可以设置会话属性 [skip_redundant_sort](../configuration/session-usage.md#skip_redundant_sort)。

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

金额为空的交易默认排在非空交易之后。即使把金额改成升序，空值也仍在最后，见[三行示例](../migration/README.md#用三行核对空值位置)。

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
