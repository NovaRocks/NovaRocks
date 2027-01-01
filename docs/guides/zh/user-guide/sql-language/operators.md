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

# 运算符、谓词与三值逻辑

[SQL 语言](README.md) · [类型选择](conversion.md) · [条件函数](predicates.md#条件函数)

## 怎样读一个表达式

括号先决定组合。下表按常用运算符结合的紧密程度排列，同一级的算术运算从左向右结合。结合顺序用于解释表达式的含义，运行中优化器可以改写或提前求值。

| 从紧到松 | 用途 | 例子与边界 |
|---|---|---|
| `a[i]`、`r.field` | 取元素或字段 | 数组位置从 1 起。ROW 按字段名访问。Map 用键，缺键时可选 `element_at` |
| 一元 `+`、`-` | 数值符号 | 对有符号整数的最小值取反要考虑上界 |
| `*`、`/`、`%` | 乘、除、取余 | 整数商向零截断，负数取余与被除数同号。整数零分母报错 |
| `+`、`-` | 加减、日期与间隔 | `DATE '2024-02-29' + INTERVAL '1' DAY` 得到 3 月 1 日。月份运算见[日期](../functions/datetime.md) |
| `\|\|` | 调用相应的拼接重载 | 文本、字节或数组必须符合[签名](../functions/index.md#c)。数字与文本先显式转换 |
| `=`、`<>`、`!=`、`<`、`<=`、`>`、`>=`，以及范围和成员谓词 | 产生布尔值或 NULL | 需要两次比较时写 `lo <= x AND x <= hi` |
| `NOT`、`AND`、`OR` | 依次为否定、合取、析取 | 混用时给业务条件加括号，尤其是 OR 两侧都有其他限制时 |

```sql
SELECT 2+3*4, (2+3)*4, -7/2, -7%2;
SELECT TRUE OR FALSE AND FALSE, (TRUE OR FALSE) AND FALSE, NOT 2=3;
SELECT ARRAY[1,2] || ARRAY[3], 'A' || CAST(12 AS VARCHAR);
```

三条依次得到 `14, 20, -3, -1`，`true, false, true`，以及 `[1,2,3]` 和 `A12`。直接写 `1 || 'x'` 找不到匹配的重载。

## NULL 参与逻辑判断

| p | NOT p | p AND TRUE | p AND FALSE | p AND NULL | p OR TRUE | p OR FALSE | p OR NULL |
|---|---|---|---|---|---|---|---|
| TRUE | FALSE | TRUE | FALSE | NULL | TRUE | TRUE | TRUE |
| FALSE | TRUE | FALSE | FALSE | FALSE | TRUE | FALSE | NULL |
| NULL | NULL | NULL | FALSE | NULL | TRUE | NULL | NULL |

普通等值和不等比较遇到 NULL 得到 NULL。`IS NULL` 检查单值。把两边都为 NULL 视为相同可用 `IS NOT DISTINCT FROM`。`IS DISTINCT FROM` 反过来判断差异。这两种判断的结果总能确定。`WHERE` 和 `HAVING` 只保留 TRUE，外连接的 ON 未命中还可能补行，见[匹配行数](../sql-statements/join.md)。

## 范围、集合和文本

- `x BETWEEN lo AND hi` 同时包含端点，不交换反向边界。端点次序不定时写 `BETWEEN SYMMETRIC`，见[范围端点](predicates.md#比较范围与空值)。`NOT BETWEEN` 对判断取反。
- `x IN (...)` 找到任一相等项就为真。没有命中且有未知比较时得到 NULL。`NOT IN` 对结果取反，不能将未知变为真。行值也可以逐项匹配，如 `(1,2) IN ((1,2),(3,4))`。
- `LIKE` 匹配完整字符串，`ESCAPE` 指定转义字符。查找内部片段可以使用两端的百分号。正则定位返回位置，见[正则](../functions/strings.md)。

```sql
SELECT 1 WHERE 1 NOT IN (2, NULL);
SELECT x FROM (VALUES 1,2,NULL) t(x)
WHERE NOT EXISTS (SELECT 1 FROM (VALUES 2,NULL) s(y) WHERE s.y=t.x)
ORDER BY x NULLS LAST;
SELECT 'abc' LIKE 'b', regexp_position('abc','b'), 'abc' LIKE '%b%';
```

第一条没有输出行。第二条对每个 x 只问有没有相等行，保留 1 和 NULL。2 找到了匹配项。若空键也要被排除，须额外决定怎样处理左边的 NULL，或使用空值相等的比较。两种排除写法在允许空值时不能直接互换。最后一条是 false、2、true。

## 金额在哪一步丢了精度

将发票金额和数量写成精确十进制字面量。先看每个子表达式的类型，尤其是分支合并和除法。

```sql
WITH x(a,b) AS (VALUES (DECIMAL '12.30', DECIMAL '2.5'))
SELECT a+b,typeof(a+b), a*b,typeof(a*b),a/b,typeof(a/b),
       typeof(CASE WHEN true THEN a ELSE b END),typeof(a+DOUBLE '2.5') FROM x;
SELECT CAST(7/2 AS DECIMAL(5,2)),CAST(7 AS DECIMAL(5,2))/2;
```

| 表达式 | 值 | 类型与原因 |
|---|---|---|
| a+b | 14.80 | decimal(5,2)，按较大小数位对齐，留出进位 |
| a*b | 30.750 | decimal(6,3)，本例小数位相加 |
| a/b | 4.920000 | decimal(9,6)，本例商保留六位 |
| CASE 的两支 | 12.30 | decimal(4,2)，两个分支共用能容纳两者的类型 |
| 加 DOUBLE | 近似数 | double，不能再据小数点后的显示位数证明精确 |

这里的位数只描述这组操作数。临近 38 位时要检查实际 `typeof`、中间值和最终能否表示。第二句先做整数除法再转换得到 3.00，先把被除数转为小数得到 3.5。已经丢失的余数无法靠补零恢复。计算单价时还要检查[分母和失败值](../functions/math.md#负金额和异常数值)。
