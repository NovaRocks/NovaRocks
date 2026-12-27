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

# SQL 类型、表达式和 NULL

[运算符优先级与三值逻辑](operators.md) · [逐项查条件函数](predicates.md#条件函数)

[标识符、保留字和作用域](names.md) · [数据类型与声明范围](types.md) · [类型推断与转换](conversion.md)

[函数与运算符](../functions/README.md) · [按名称查公开签名](../functions/index.md)

[用户手册](../README.md) · [语句索引](../sql-statements/README.md) · [迁移检查](../migration/README.md)

SQL 使用 Trino 方言。字符值写成 `'Asia'`，标识符需要引用时用双引号，例如 `"sales$snapshots"`。名字通常写成 `catalog.schema.table`。给表取别名之后，在这一层查询里用别名限定列。

从[字面量、类型与转换](types.md)查找限定名、精度、集合和时间表示，或通过[条件、比较与错误处理](predicates.md)核对范围端点、文本匹配与空值。下列查询都可以在没有外部表的实例中运行。

## 选择类型

| 数据 | 常用 SQL 类型 | 注意事项 |
|---|---|---|
| 计数和整数 | TINYINT、SMALLINT、INTEGER、BIGINT | 整数除法保留整数结果。需要小数时先转换操作数。 |
| 金额和测量值 | DECIMAL(p,s)、REAL、DOUBLE | DECIMAL 固定精度和小数位，浮点运算存在舍入误差。 |
| 文本、字节、真假 | VARCHAR、VARBINARY、BOOLEAN | 字节和文本使用不同类型。布尔表达式也可以为 NULL。 |
| 时间 | DATE、TIMESTAMP、TIMESTAMP WITH TIME ZONE | 区分本地时间和带时区的时间点。迁移前核对精度和会话时区。 |
| 集合与结构 | ARRAY、MAP、ROW | 用 `ARRAY[1, 2]`、`MAP(ARRAY['a'], ARRAY[1])`、`ROW(1, 'a')` 构造。 |

常量能在表达式中计算，不代表目标表允许写入相同类型。写 Iceberg 前再看[表类型映射](../connectors/iceberg/data-types.md)。

## 类型转换和运算符

```sql
SELECT 5 / 2, CAST(5 AS DOUBLE) / 2;
SELECT CAST('42' AS INTEGER), TRY_CAST('bad' AS INTEGER), coalesce(NULL, 7);
```

第一行得到 2 和 2.5。第二行得到 42、NULL 和 7。用 `TRY_CAST` 处理允许失败的值转换，再用 `coalesce` 提供有业务意义的缺省值。缺列、未知类型等分析错误仍需修正 SQL。

## NULL 和筛选

```sql
SELECT (NULL = NULL), (NULL IS NULL), (1 NOT IN (2, NULL));
SELECT count(*), count(x), sum(x) FROM (VALUES (1), (NULL)) AS t(x);
```

第一行是 NULL、true、NULL。比较、IN 和 NOT IN 可能得到未知值，WHERE 只保留 true。用 `IS NULL` 判断空值。第二行是 2、1、1，`count(*)` 数行，`count(x)` 和求和跳过空值。
