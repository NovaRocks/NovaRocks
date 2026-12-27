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

# 标量函数

[函数与运算符](README.md) · [签名索引](index.md)

## 清理字符串

```sql
SELECT upper(trim('  nova  ')), substr('NovaRocks', 5, 5);
```

结果为 `NOVA` 和 `Rocks`。`trim` 去掉首尾空格，`upper` 转大写。`substr` 的正起点从 1 数起，第 5 个字符是 R。

## 日期加减

```sql
SELECT date_add('day', 1, DATE '2024-02-28');
```

返回日期 `2024-02-29`。这里使用日期字面量，按日历加一天。要减一天可把第二个参数改成 `-1`。
处理带时区的时间戳时，先核对[对应的重载](index.md#d)及列类型。

### 求整月的起止日期

```sql
SELECT date_trunc('month', DATE '2025-02-18') AS month_start,
       date_add('month', 1, DATE '2025-02-01') AS next_month,
       date_diff('day', DATE '2025-02-01', DATE '2025-03-01') AS days_in_month;
```

| month_start | next_month | days_in_month |
|---|---|---:|
| 2025-02-01 | 2025-03-01 | 28 |

`date_trunc` 把日期截到月初。从月初加一个月得到下月月初，`date_diff` 按“结束日期减开始日期”计算天数。按月筛选 DATE 列时，用 `sale_date >= DATE '2025-02-01' AND sale_date < DATE '2025-03-01'`。这样相邻两个月不会同时计入 3 月 1 日的订单。

## 数组取值

```sql
SELECT cardinality(ARRAY[10, 20]), element_at(ARRAY[10, 20], -1), element_at(ARRAY[10, 20], 3);
```

结果为 `2, 20, NULL`。`cardinality` 计算元素个数。`element_at` 的正下标从 1 开始，负数从尾部数起，超出长度时返回 NULL。要让每个元素独占一行，见[展开数组](README.md#展开数组)。

## 区分转换失败和业务默认值

```sql
SELECT coalesce(try_cast('bad' AS integer), 0), NULLIF(3, 3);
```

结果为 `0, NULL`。`try_cast` 无法把字符串转成整数时产生 NULL，`coalesce` 选择第一个非 NULL 的值，`NULLIF` 在两值相等时返回 NULL。后项含子查询时，参阅[分支和异常](../sql-language/predicates.md#分支和异常)了解哪些错误会先发生。
如果原始金额是文本，直接把转换失败的值补成零，会混淆三种情况。下面保留原始值用于判断原因。

```sql
WITH raw(id, amount_text) AS (
    VALUES (1, ' 100 '), (2, '0'), (3, 'bad'), (4, NULL)
),
parsed AS (
    SELECT id, amount_text, try_cast(trim(amount_text) AS INTEGER) AS amount
    FROM raw
)
SELECT id, amount,
       CASE
           WHEN amount_text IS NULL THEN 'missing'
           WHEN amount IS NULL THEN 'invalid'
           ELSE 'ok'
       END AS status
FROM parsed
ORDER BY id;
```

| id | amount | status |
|---:|---:|---|
| 1 | 100 | ok |
| 2 | 0 | ok |
| 3 | NULL | invalid |
| 4 | NULL | missing |

第 2 行是明确填入的零。第 3 行有值却无法转换，第 4 行从源头就没有值。`CASE` 先检查原始列，再检查转换结果，才能分别标记。需要让错误中止查询时，使用 `CAST`。例如 `SELECT CAST('bad' AS INTEGER)` 会返回 `INVALID_CAST_ARGUMENT`。

## 计算百分比并处理零分母

```sql
SELECT revenue, goal,
       round(100.0 * CAST(revenue AS DOUBLE) / nullif(goal, 0), 1) AS pct
FROM (VALUES (400, 500), (200, 0), (100, 300), (0, 250)) AS t(revenue, goal)
ORDER BY revenue DESC;
```

| revenue | goal | pct |
|---:|---:|---:|
| 400 | 500 | 80.0 |
| 200 | 0 | NULL |
| 100 | 300 | 33.3 |
| 0 | 250 | 0.0 |

`nullif(goal, 0)` 把零目标转成 NULL，此时达成率没有定义。目标为 250、实际为零的那一行才是 0%。如果直接用两个整数相除，`100 / 300` 会得到 0。示例先转为 DOUBLE，再把百分比四舍五入到一位小数。金额本身可按业务精度保留为整数最小单位或 DECIMAL。

## 类型、单位与运行环境

[显式类型转换](../sql-language/README.md)会产生目标类型的值。下面的函数可检查类型、解析单位或读取运行环境。SQL 数据量函数的单位范围与部署配置解析器应分别核对。

### `typeof`

<!-- doc:function -->

`typeof(any) → varchar`

返回表达式的 SQL 类型文本，保留精度等声明信息。即使值为空也可询问其类型。

`SELECT typeof(CAST(NULL AS INTEGER))` 得到 `"integer"`。

### `parse_data_size`

<!-- doc:function -->

`parse_data_size(varchar(x)) → decimal(38,0)`

输入非负十进制数紧跟 B、kB、MB、GB、TB、PB、EB、ZB 或 YB。逐级乘 1024 后截去不足一字节的部分。大小写敏感，1KB 和数字单位间有空格都无效。

`SELECT CAST(parse_data_size('1.5kB') AS BIGINT)` 得到 `1536`。

### `parse_presto_data_size`

<!-- doc:function -->

`parse_presto_data_size(varchar(x)) → decimal(38,0)`

与 [parse_data_size](#parse_data_size) 使用相同单位与 DECIMAL 返回类型。后续转 BIGINT 时另查是否越界。

`SELECT CAST(parse_presto_data_size('1MB') AS BIGINT)` 得到 `1048576`。

### `current_groups`

<!-- doc:function -->

`current_groups() → array(varchar)`

读取当前身份的组名数组，依赖服务端组配置。空数组也有元素类型，组名和顺序不要写死。

`SELECT typeof(current_groups())` 得到 `"array(varchar)"`。

### `uuid`

<!-- doc:function -->

`uuid() → uuid`

无参生成新的 UUID，按 UUID 类型比较，不能用固定字符串断言每次生成结果。

`SELECT typeof(uuid())` 得到 `"uuid"`。

### `sleep`

<!-- doc:function -->

`sleep(bigint) → boolean`

指定等待秒数，完成时返回 true。只作诊断，长等待和逐行调用都会占用执行资源。

`SELECT sleep(0)` 得到 `true`。

## 终端颜色

### `color`

<!-- doc:function -->

`color(varchar(x)) → color`

八个系统色名是 `black`、`red`、`green`、`yellow`、`blue`、`magenta`、`cyan` 和 `white`，大小写均可。三位十六进制写法 `#rgb` 把每位重复一次。客户端把 `color('#f00')` 显示为 `#ff0000`，六位写法不能直接传给 `color`。

`color(double, color, color) → color` 和 `color(double, double, double, color, color) → color`

用两个 RGB 颜色作端点，按色相、饱和度和亮度插值。三参形式把比例限制在 0 到 1 之间。五参形式先用 `(value - low) / (high - low)` 算出比例。系统色不能作为插值端点。

`SELECT color(0.5, color('#f00'), color('#00f'))` 得到 `#00ff00`。

### `rgb`

<!-- doc:function -->

`rgb(bigint, bigint, bigint) → color`

按红、绿、蓝顺序传入 0 到 255 之间的整数。COLOR 支持相等判断、分组和去重，不支持排序。系统色和 RGB 色即使看起来相同也保留独立的值。

`SELECT rgb(255, 0, 0) = color('#f00'), rgb(255, 0, 0) = color('red')` 得到 `true` 和 `false`。

### `render`

<!-- doc:function -->

`render(varchar(x), color)`、`render(bigint, color)` 和 `render(double, color)` 返回带 ANSI 前景色和末尾重置序列的字符串。RGB 输入会映射到终端的 216 色调色板。返回类型的声明长度分别是 x 加 15（至多 2147483647）、35 和 41。

`render(boolean) → varchar(16)` 把真值显示为绿色 ✓，假值显示为红色 ✗。不支持颜色的客户端可以用十六进制检查控制字节。

`SELECT to_hex(to_utf8(render('x', color('red'))))` 得到 `1B5B33383B353B316D781B5B306D`。
