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

`BETWEEN` 包含上下两个端点。连续的日期区间常写 `d >= start_date AND d < next_start`，避免重复计算交界处。当前版本有一处限制，纯常量 `SELECT 4 BETWEEN 4 AND 7` 会返回 `GENERIC_INTERNAL_ERROR`。同一判断写成 `SELECT 4 >= 4 AND 4 <= 7` 得到 true。

普通比较 `9 = NULL`、`9 <> NULL` 都是 NULL。需要把两个空值看成相同时，用 `IS NOT DISTINCT FROM`。两个 NULL 互相比较时它返回 true。用作连接条件前注意两边的多行 NULL 也会互相匹配。

```sql
SELECT NOT NULL, FALSE AND NULL, TRUE OR NULL, TRUE AND NULL;
SELECT 1 IN (1, NULL), 1 NOT IN (2, NULL), NULL IS DISTINCT FROM NULL;
```

第一条依次得到 NULL、false、true、NULL。`AND` 有一项明确为假就能判断为假，`OR` 有一项为真就能判断为真。逻辑运算按 `NOT`、`AND`、`OR` 的顺序结合，混用时用括号分组。

第二条得到 true、NULL、false。在列表里找到 1 就能判定命中。找不到 1 且还有未知项时，不能断言 1 一定没出现。`WHERE`、`HAVING` 只保留 true，排除名单含空值时可用[按键匹配的 EXISTS](../sql-statements/join.md)。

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
