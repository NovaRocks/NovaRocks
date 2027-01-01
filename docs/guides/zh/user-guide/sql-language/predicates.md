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

# 条件、比较与错误处理

[SQL 语言](README.md) · [类型转换](types.md) · [WHERE 与 HAVING](../sql-statements/select.md)

## 比较范围与空值

```sql
SELECT x, x IS DISTINCT FROM 4 AS differs,
       x IS NOT DISTINCT FROM 4 AS same, x BETWEEN 4 AND 7 AS in_range
FROM (VALUES 3, 4, 7, NULL) AS t(x)
ORDER BY x NULLS LAST;
```

| x | differs | same | in_range |
|---:|---|---|---|
| 3 | true | false | false |
| 4 | false | true | true |
| 7 | true | false | true |
| NULL | true | false | NULL |

`BETWEEN` 包含上下两个端点。连续的日期区间常写 `d >= start_date AND d < next_start`，避免重复计算交界处。下界大于上界时，没有值满足条件。

两个端点谁大谁小不确定时，写 `BETWEEN SYMMETRIC`。

```sql
SELECT 5 BETWEEN 9 AND 1, 5 BETWEEN SYMMETRIC 9 AND 1,
       5 BETWEEN SYMMETRIC NULL AND 3;
```

结果依次为 false、true、NULL。`x BETWEEN SYMMETRIC a AND b` 相当于 `x BETWEEN a AND b OR x BETWEEN b AND a`，三个操作数各计算一次。第三项不知道另一个端点够不够大，所以是 NULL。`BETWEEN ASYMMETRIC` 与不写相同。

普通比较 `9 = NULL`、`9 <> NULL` 都是 NULL。需要把两个空值看成相同时，用 `IS NOT DISTINCT FROM`。两个 NULL 互相比较时它返回 true。用作连接条件前注意两边的多行 NULL 也会互相匹配。

```sql
SELECT NOT NULL, FALSE AND NULL, TRUE OR NULL, TRUE AND NULL;
SELECT 1 IN (1, NULL), 1 NOT IN (2, NULL), NULL IS DISTINCT FROM NULL;
```

第一条依次得到 NULL、false、true、NULL。`AND` 有一项明确为假就能判断为假，`OR` 有一项为真就能判断为真。逻辑运算按 `NOT`、`AND`、`OR` 的顺序结合，混用时用括号分组。

第二条得到 true、NULL、false。在列表里找到 1 就能判定命中。找不到 1 且还有未知项时，不能断言 1 一定没出现。`WHERE`、`HAVING` 只保留 true，排除名单含空值时可用[按键匹配的 EXISTS](../sql-statements/join.md)。

## 成员判断与量词比较

```sql
SELECT 2 IN (VALUES 1, NULL), 2 > ANY (VALUES 1, NULL),
       2 > ALL (VALUES 1, NULL), 2 > ALL (SELECT 3 WHERE FALSE);
```

结果依次为 NULL、true、NULL、true。`ANY` 和 `SOME` 表示至少一个满足，`ALL` 表示全部满足。空集的 ANY 为 false，ALL 为 true，即使左值为 NULL 也一样。对于非空集，ANY 有真即为真，ALL 有反例即为假。未能确定结果且有顶层空值时返回 NULL。比较 `= ALL` 时还要检查右集的最小值和最大值是否相等，因此 `NULL = ALL (VALUES 1,2)` 返回 false。

```sql
WITH t(k, v) AS (VALUES (1, CAST(NULL AS INTEGER)), (2, 2))
SELECT k, ROW(k,v) IN (SELECT k,v FROM t) AS independent_hit,
       ROW(k,v) IN (SELECT h.k,h.v FROM t h WHERE h.k=t.k) AS correlated_hit
FROM t ORDER BY k;
```

结果是 (1,true,false)、(2,true,true)。第一行有两个字段，只有第二个字段为空。独立子查询取值时，两个相同位置的空字段可以匹配。相关子查询对非空的行做普通相等比较，只有明确相等才算命中。整个值为 SQL NULL 时，IN 面对非空集返回 NULL。NOT IN 对 IN 的结果取反。EXISTS 只判断是否有行，即使唯一一行是 NULL，也返回 true。

多列子查询按可见列的顺序比较。`ROW(1,2) IN (SELECT 1,2)` 返回 true，`SELECT ROW(1,2)` 则只返回一列。数组和可排序的行按位置比较，先遇到不同项就能决定大小，先遇到未知项则返回 NULL。数组的共同前缀相同且非空时，较短的数组在前。min 和 max 保留胜出的整个值。MAP 可以判断成员，不能用作大小比较的界。

直接用 IN 筛行时，默认开启的 `rewrite_filtering_semi_join_to_inner_join` 允许独立正向过滤按普通等号比较。此时 NaN 不匹配 NaN。设为 false 后，非空值按身份比较，NaN 可以命中 NaN。投影取值、独立 NOT IN 和更新目标保留身份比较。聚合 FILTER 只在所有保留的聚合都带条件且无需保留分组时，才可提前筛掉全部条件都不满足的行。

## 匹配文本

```sql
SELECT 'A_1' LIKE 'A!_%' ESCAPE '!', 'A_1' LIKE 'a%', 'A' || 'B';
```

得到 true、false、AB。`LIKE` 匹配整个字符串，`%` 表示零个或多个字符，`_` 表示一个字符。这里的 `!_` 只匹配下划线。匹配区分大小写。`||` 拼接文本，有一项为 NULL 时结果为 NULL。

## 分支和异常

```sql
SELECT CASE WHEN NULL IS NULL THEN 'missing' ELSE 'other' END,
       IF(NULL, 1, 2),
       CASE CAST(NULL AS INTEGER) WHEN NULL THEN 1 ELSE 2 END;
SELECT TRY(CAST('x' AS INTEGER)), TRY(7 / 0), 7 / NULLIF(0, 0);
```

- 第一条分别返回 missing、2、2。搜索式 `CASE` 从上到下取首个为真的条件。`IF` 的条件为 NULL 时走第三个参数。简单 `CASE x WHEN y` 采用相等比较，判断缺失值要单列 `WHEN x IS NULL`。
- 第二条三列均为 NULL。`TRY` 可把这里的无效转换和除零转换为空值。`NULLIF` 先把零分母变为 NULL。`COALESCE` 取首个非空值，只在确实需要默认值时使用。统计中应先分清[补零对平均值的影响](../functions/aggregate.md)。

同一行的 `txt` 都是坏 JSON。下面三条查询请分别运行。

```sql
SELECT COALESCE(p, IF(json_parse(txt) IN (JSON '1'), 'T', 'F'))
FROM (VALUES ('keep', 'bad')) AS t(p, txt);

SELECT TRY(IF(flag, IF(json_parse(txt) IN (SELECT JSON '1'), 'T', 'F'), 'skip'))
FROM (VALUES (FALSE, 'bad')) AS t(flag, txt);

SELECT IF(TRY(json_parse(txt)) IN (SELECT JSON '1'), 'T', 'F')
FROM (VALUES ('bad')) AS t(txt);
```

第一条返回 `keep`。普通列表在标量表达式内，前项已有值时跳过后项。
第二条的子查询可能先用输入行计算成员判断，再把结果交给 IF。只要坏行到达这个探测步骤，
解析就会令整句报 `INVALID_FUNCTION_ARGUMENT`，外层 TRY 捕获不到它。
第三条把 TRY 放在解析处，坏文本变成 SQL NULL，与非空右集比较得到未知，IF 返回 `F`。
只在确实希望忽略这类解析错误时使用第三种写法。

下面三条是彼此独立的反例。客户端遇错即停时逐条运行。

```sql
SELECT 1 = '1';
SELECT CAST('bad' AS INTEGER);
SELECT 7 / 0;
```

| 错误名 | 发生原因 | 可以怎样处理 |
|---|---|---|
| `TYPE_MISMATCH` | 整数和字符串无法直接比较 | 先统一类型，外层 TRY 无法修正不合法的输入类型 |
| `INVALID_CAST_ARGUMENT` | 文本不是整数 | 修正源值，或用 TRY_CAST 并保留异常计数 |
| `DIVISION_BY_ZERO` | 计算时分母为零 | 用 NULLIF 处理，业务上需要区分未定义和零 |

## 条件函数

分支先确定公共结果类型，再按需要选择值。以下例子把错误放进未选分支，说明这些条件形式的行为。不能据此假定任意函数的所有参数或独立过滤条件都按文本顺序执行。

### CASE

`CASE x WHEN a THEN v … ELSE d END` 按相等关系比较。`CASE WHEN p THEN v … ELSE d END` 可直接检测范围与空值。按书写顺序取第一个命中的值，没有命中且省略 ELSE 时返回 NULL。`CASE WHEN 2>1 THEN 'ok' ELSE CAST(1/0 AS VARCHAR) END` 得到 ok。混用数字和字符串时先决定要输出的类型。

### `if`

<!-- doc:function -->

`if(condition, yes, no)` 选择公共类型的一个分支。只有 TRUE 选择 yes。`if(NULL,1,2)` 得到 2。省略第三项时未命中返回 NULL，例如 `if(FALSE,7)`。两参数写法由语法处理，公开索引列出三参数重载。

### `coalesce`

<!-- doc:function -->

`coalesce(x, …)` 至少接受两项，依次选择首个非空值，全空时返回 NULL。后面的值只在需要时计算，`coalesce(5, 7/0)` 得到 5。各项需要可合并的结果类型。`coalesce(CAST(NULL AS INTEGER), BIGINT '7')` 得到 BIGINT 的 7。过早补零会影响 [avg 的分母](../functions/aggregate.md)。

### `nullif`

<!-- doc:function -->

`nullif(x, y)` 在两者相等时返回 NULL，否则保留第一项。`nullif(1,NULL)` 得到 1，`nullif(1,1)` 得到 NULL。用于除法前处理零分母时，结果为空表示比率无定义。

### `try`

<!-- doc:function -->

`try(expression)` 成功时保留表达式类型与结果，对可处理的除零、越界、非法转换或部分参数错误返回 NULL。`try(ARRAY[1][0])` 和 `try(2147483647+1)` 均返回 NULL。`try(1='bad')` 在类型分析时已失败。不要用它掩盖读表失败或权限问题。

### `greatest`

<!-- doc:function -->

`greatest(x, …)` 在同一行内按公共类型取最大值，有任意一项为 NULL 就返回 NULL。`greatest('11','2')` 返回字符串 2，若按数字比较应先转换。跨行比较见 [max](../functions/statistics.md)。

### `least`

<!-- doc:function -->

`least(x, …)` 取同一行的最小值，`least(3,2,1)` 得到 1，`least(1,NULL,3)` 得到 NULL。希望忽略缺失值时先显式处理缺失条件。

### 一起验证

```sql
SELECT IF(false,7/0,9), IF(NULL,1), coalesce(NULL,5), coalesce(1, 7/0), nullif(1,1);
SELECT greatest(1,3,2), least(1, NULL,3), greatest(NULL,1);
SELECT TRY(ARRAY[1][0]), COALESCE(5,7/0), nullif(NULL,2), TRY(2147483647+1);
```

第一条是 9、NULL、5、1、NULL。第二条是 3、NULL、NULL。第三条只有第二列得到 5，其余为 NULL。
