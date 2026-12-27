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

# 类型推断、CAST 和 TRY_CAST

[SQL 语言](README.md) · [类型取值范围](types.md) · [条件与错误](predicates.md)

## 先确定表达式在哪里取得类型

```sql
SELECT typeof(NULL), typeof(2147483648), typeof(ARRAY[1,2.5]),
       typeof(CASE WHEN true THEN 1 ELSE BIGINT '2' END);
SELECT CAST(7 / 2 AS DOUBLE), CAST(7 AS DOUBLE) / 2, CAST(-1.255 AS DECIMAL(4,2));
```

第一条依次是 `unknown`、`bigint`、`array(decimal(11,1))`、`bigint`。数组需要统一的元素类型。这里要保留 INTEGER 能表示的十位整数和一位小数。CASE 的所有结果分支一起决定类型，包括运行时不会选中的分支。类似地，VALUES 的同一列、集合运算对应列也需要共同类型。函数调用另按实际参数个数和类型选择已安装的重载。

第二条得到 3.0、3.5、−1.26。第一列表达式先完成了整数除法。第二列先扩大被除数，第三列按目标小数位舍入。缩小精度后，舍入进位也可能使整数部分越界。整数窄化时 `CAST(128 AS TINYINT)` 返回 `NUMERIC_VALUE_OUT_OF_RANGE`。

## 选用哪一种转换

| 形式 | 何时使用 | 失败时 |
|---|---|---|
| 隐式转换 | 可以确认公共类型，允许系统扩展数值表示 | `ARRAY[1,'1']` 无公共类型，返回 `TYPE_MISMATCH`。先决定是数值还是文本 |
| `CAST(value AS type)` | 要求所有非空值都合法 | `CAST('bad' AS INTEGER)` 使查询失败，返回 `INVALID_CAST_ARGUMENT` |
| `TRY_CAST(value AS type)` | 允许将坏值单独识别并保留原行 | 合法的转换遇到不可解析值或超范围值时可返回 NULL。原始 NULL 也会得到 NULL |
| `TRY(expression)` | 表达式还可能出现除零等可处理的计算错误 | 只能处理相应求值错误。缺列、类型不合法和未知函数在求值前处理 |

```sql
SELECT TRY_CAST(128 AS TINYINT), TRY_CAST(-129 AS TINYINT), CAST('TRUE' AS BOOLEAN);
SELECT TRY_CAST(ARRAY['1','x'] AS ARRAY(INTEGER));
SELECT transform(ARRAY['1','x'], s -> TRY_CAST(s AS INTEGER));
```

第一条是 NULL、NULL、true。第二条在整个数组上转换，一个元素失败后整列为 NULL。第三条把转换放到每个元素上，保留位置和合法值，得到 `[1,NULL]`。选择处理粒度前先确定哪些原始数据不能丢。

以下两条分别执行。第一条的 DECIMAL 小数位超过总位数，得到 `INVALID_FUNCTION_ARGUMENT`。第二条的时间精度越界，得到 `TYPE_MISMATCH`。修正声明后才进入值转换。

```sql
SELECT TRY_CAST('123' AS DECIMAL(2,3));
SELECT CAST(NULL AS TIME(13));
```

把字符串转为带时区的时间前先确认它记录的是某地的钟面时间还是绝对时间。把 JSON 文本转成已解析文档用 [json_parse](../functions/json.md)，直接转成 JSON 字符串会保留文本本身。

参见[文本金额写入实测](../connectors/iceberg/dml.md#文本金额会写成什么)，对照 NaN、无穷值、无法解析的文本与必填列拒绝时的快照。
