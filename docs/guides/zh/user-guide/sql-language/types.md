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

# 字面量、类型与转换

[SQL 语言](README.md) · [条件与比较](predicates.md) · [Iceberg 列类型](../connectors/iceberg/data-types.md)

## 名字与值

```sql
SELECT "Order ID" AS id, 'O''Brien' AS customer
FROM (VALUES 7) AS t("Order ID");
```

结果是 `7` 和 `O'Brien`。双引号把包含空格、保留字或特殊字符的名字括起来。字符串里的单引号写两次。引用三段名的某一段时，分别为那一段加引号，例如 `lake.shop."sales$snapshots"`。`"lake.shop.sales"` 是一个名字。

`FROM lake.shop.sales AS s` 之后，用 `s.amount`。同一层再用 `sales.amount` 可能得到 `COLUMN_NOT_FOUND`。多张表都有 `id` 时分别写 `s.id`、`d.id`。下面的反例可以独立验证别名的作用域，改用 `b.id` 即可读到 1。

```sql
WITH a AS (SELECT 1 AS id) SELECT a.id FROM a AS b;
```

## 数值怎样选类型

```sql
SELECT typeof(1), typeof(1.0), typeof(1e0), typeof('abc');
SELECT 7 / 2, 7 % 2, 7e0 / 2;
```

第一行依次为 `integer`、`decimal(2,1)`、`double`、`varchar(3)`。第二行依次为 3、1、3.5。给已经完成的整数除法加外层 `CAST` 无法找回小数部分。

| 需要 | 类型和范围 | 注意事项 |
|---|---|---|
| 有符号整数 | `TINYINT`、`SMALLINT`、`INTEGER`、`BIGINT` 分别占 8、16、32、64 位 | 按最大可能值选类型，计算中间值也要放得下 |
| 固定小数位 | `DECIMAL(p,s)` 的总位数 p 取 1 至 38，s 取 0 至 p | 最多有 p − s 位整数。省略 s 时取 0，两个参数都省略时为 (38,0) |
| 近似测量 | `REAL`、`DOUBLE` 对应 32、64 位浮点数 | 科学记数法字面量是 DOUBLE。核账时优先明确小数位 |
| 不同精度的数值 | `NUMBER`，例如 `CAST('1.23' AS NUMBER)` | 与 DECIMAL 分别检查函数签名和写入目标，不能据此推断可互换 |

```sql
SELECT CAST(1.255 AS DECIMAL(4,2)),
       TRY_CAST('100.00' AS DECIMAL(4,2)),
       TRY_CAST('bad' AS INTEGER);
```

得到 1.26、NULL、NULL。第二项超过能容纳的两位整数，第三项无法解析。批量导入时保留原始文本，用 `原值 IS NOT NULL AND 转换值 IS NULL` 统计坏值。`DECIMAL(39,0)` 或 `DECIMAL(4,5)` 本身无效，改用 `TRY_CAST` 也要先修正类型声明。

## 文本、字节和结构

```sql
SELECT CAST('A' AS CHAR(4)), CAST('abcd' AS VARCHAR(2)), to_hex(X'4142');
SELECT ARRAY[7,9][1], element_at(ARRAY[7,9], -1),
       element_at(map(ARRAY['a'],ARRAY[2]), 'b');
SELECT CAST(ROW(4, 'sh') AS ROW(id INTEGER, city VARCHAR)).city;
```

- 定长 `CHAR(4)` 在 A 后补三个空格，显式转 `VARCHAR(2)` 只保留 ab。`X'4142'` 是两个字节的 `VARBINARY`，十六进制显示为 4142。文本和字节转换可用 `to_utf8` 与 `from_utf8`。
- `ARRAY` 的第一个位置是 1。第二条得到 7、9 和 NULL。`element_at` 支持从末尾倒数，查不到 MAP 键时返回 NULL。`ARRAY[7][0]` 会报 `INVALID_FUNCTION_ARGUMENT`。
- `ROW` 里各字段可用不同类型。为字段命名后用点号访问，结果为 sh。JSON 文本需要先解析才能当作 JSON 值处理。已有 [VARIANT 列](../connectors/iceberg/variant.md)另有类型和访问限制。
- `UUID` 可从标准文本显式转换，例如 `CAST('00000000-0000-0000-0000-000000000001' AS UUID)`。`IPADDRESS`、`HYPERLOGLOG`、`P4HYPERLOGLOG`、`QDIGEST`、`TDIGEST` 的 SQL 类型声明当前不受支持。

## 日期、时间和时区

`DATE` 只含日历日期。`TIME` 表示日内时间，`TIME '08:30:00+08:00'` 还带偏移量。`TIMESTAMP` 表示日期和当地钟面时间。需要比较不同时区的同一时刻时，使用 `TIMESTAMP WITH TIME ZONE`。`INTERVAL` 表示间隔，按月和按天移动的结果在月末可能不同。

```sql
SELECT DATE '2024-02-28' + INTERVAL '1' DAY,
       TIMESTAMP '2024-02-29 23:30:00 UTC' AT TIME ZONE 'Asia/Shanghai';
SELECT CAST(TIMESTAMP '2024-02-29 12:34:56.123456' AS VARCHAR),
       typeof(TIMESTAMP '2024-02-29 12:34:56.123456');
```

闰年的 2 月 28 日加一天得到 2 月 29 日。第二个值换到上海时间已经是 3 月 1 日 07:30。按天分组时先选业务时区，再取日期。

第二条查询可以同时检查小数秒和精度，得到 `2024-02-29 12:34:56.123456` 和 `timestamp(6)`。HTTP 客户端未声明 `PARAMETRIC_DATETIME` 时，时间列可能只显示三位小数。核对精度时一并检查客户端能力、表达式类型和写入目标。
