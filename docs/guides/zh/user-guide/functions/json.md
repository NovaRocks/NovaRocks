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

# JSON、路径和空值

[函数分类](README.md) · [完整签名](index.md) · [表达式与类型](../sql-language/README.md)

从日志中取字段时，先分清输入是包含 JSON 文档的文本、SQL 标量，还是已经解析的 JSON 值。Iceberg 的 [VARIANT 类型](../connectors/iceberg/variant.md)有独立的读取限制。

## 解析与序列化

`json_parse` 把完整文档解析成 JSON。`json_scalar` 把 SQL 标量包装成 JSON 标量。`json_format` 将 JSON 序列化为文本。

```sql
SELECT json_format(json_parse('{"a":1}')), json_format(json_scalar('hi')),
       json_format(json_scalar(4));
SELECT json_format(CAST('{"a":1}' AS JSON)), json_format(CAST(ARRAY[1,2] AS JSON));
```

第一条依次得到 `{"a":1}`、`"hi"` 和 `4`。第二条把文本转成一个 JSON 字符串，外面还有一层双引号，里面的双引号会转义。数组转换得到 `[1,2]`。

## 存在性、标量与子文档

SQL/JSON 路径以 `$` 表示根。`strict` 模式对结构有严格要求，`lax` 模式可处理缺少成员等情形。`JSON_EXISTS` 判断有无匹配，`JSON_VALUE` 提取一个标量，`JSON_QUERY` 取得子文档。

```sql
SELECT json_exists('{"a":1}', 'strict $.a'),
       json_value('{"a":1}', 'strict $.a' RETURNING INTEGER),
       json_query('{"a":[1,2]}', 'strict $.a');
SELECT json_value('{"a":1}', 'lax $.b' DEFAULT 'absent' ON EMPTY),
       json_value('{"a":"x"}', 'lax $.a' RETURNING INTEGER DEFAULT -1 ON ERROR);
```

第一条得到 true、整数 1 和文本 `[1,2]`。第二条用 absent 表示没有匹配，用 −1 标记转换出错。默认值要避开业务值范围。若已有查询使用 [`json_extract_scalar`](#json_extract_scalar)，改用 `JSON_VALUE` 时请复核路径语法与错误处理。

## 构造与空值

`JSON_OBJECT` 用键值对构造对象。`JSON_ARRAY` 在下面的默认写法中跳过 SQL NULL。JSON 内部的 null、SQL NULL 和解析失败应分别计数。

```sql
SELECT json_object('id': 7, 'name': 'sh'), json_array(1, NULL, 2);
SELECT TRY(json_parse('bad')) IS NULL, json_format(json_parse('null')),
       json_parse('null') IS NULL;
SELECT variant_is_null(CAST(NULL AS VARIANT));
```

得到对象 `{"id":7,"name":"sh"}` 和数组 `[1,2]`。第二条依次为 true、文本 `null` 和 false。最后一条把 SQL NULL 传给 `variant_is_null`，结果仍为 SQL NULL。判断列本身缺失要用 `IS NULL`，检测 Variant 内的空值再用 `variant_is_null`。

## 订单明细为什么是空的

先区分原文为空和解析失败，再问路径是否存在。若在提取时就把所有异常补成 0，后面将无法区分空订单和数量为零的订单。

```sql
WITH orders(id,txt) AS (VALUES
 (1,'{"items":[2,3]}'), (2,'{}'), (3,'{"items":null}'), (4,NULL),
 (5,'{"items":[]}'), (6,'{"items":{"qty":2}}'), (7,'bad'), (8,'{"items":0}'))
SELECT id,txt IS NULL,TRY(json_parse(txt)) IS NULL,
       json_exists(txt,'lax $.items' UNKNOWN ON ERROR),
       json_query(txt,'lax $.items' NULL ON EMPTY NULL ON ERROR),
       json_value(txt,'lax $.items' RETURNING INTEGER DEFAULT 0 ON EMPTY DEFAULT 0 ON ERROR)
FROM orders ORDER BY id;
```

id 之后前三列是 BOOLEAN，子文档是 VARCHAR，最后才是 INTEGER。表中的 NULL 表示 SQL 空值，带反引号的 `null` 是四个字符。

| id | 原文为空 | 解析后为空 | 成员存在 | 子文档 | 默认补零的整数 |
|---|---|---|---|---|---:|
| 1 | false | false | true | `[2,3]` | 0 |
| 2 | false | false | false | NULL | 0 |
| 3 | false | false | true | `null` | NULL |
| 4 | true | true | NULL | NULL | NULL |
| 5 | false | false | true | `[]` | 0 |
| 6 | false | false | true | `{"qty":2}` | 0 |
| 7 | false | true | NULL | NULL | 0 |
| 8 | false | false | true | `0` | 0 |

先把 7 和原文一并留在异常清单。2 是成员缺失，3 是明确给空，5 有数组却没有元素，6 的结构不同。真正的数值 0 只有 8。即使解析成功，仍要确认生产方约定的是数组还是标量。

### 从文本到路径

```sql
SELECT typeof(json_parse('{"id":1}')),json_format(json_parse('{"id":1}')),
       json_format(CAST('{"id":1}' AS JSON));
SELECT json_query('{"items":[2,3]}','strict $.items[*]' WITH ARRAY WRAPPER),
       json_value('{"items":[2,3]}','strict $.items[0]' RETURNING INTEGER);
SELECT json_query('{"items":[2,3]}','lax $.items[*]?(@ > 1)' WITH ARRAY WRAPPER);
```

`json_parse` 按文档解析，序列化回 `{"id":1}`。把同一 VARCHAR 直接 CAST 为 JSON，得到字符串，序列化后的外层带双引号，内部双引号被转义。第二句返回文本 [2,3] 和整数 2。对象用点号，数组从 0 起算。`[*]` 选多项，过滤条件跟在选取步骤后，第三句保留两项。多项需要数组包装，别用单值提取来收集列表。

### 错误出在哪一步

以下各句分开执行，顺序与下表相同。

```sql
SELECT json_parse('bad');
SELECT json_value('bad','lax $.id' ERROR ON ERROR);
SELECT json_value('{"items":[2,3]}','strict $.items[*]' RETURNING INTEGER ERROR ON ERROR);
SELECT json_query('{"items":[2,3]}','lax $.items[?(@ > 1)]' WITH ARRAY WRAPPER);
SELECT json_value('{"id":1}', 'lax $.id' RETURNING ARRAY(INTEGER));
```

| 诊断 | 该改哪里 |
|---|---|
| INVALID_FUNCTION_ARGUMENT | 普通函数解析到坏文本，先保留原文 |
| JSON_INPUT_CONVERSION_ERROR | SQL/JSON 在处理输入时失败，尚未得到可查的文档 |
| JSON_VALUE_RESULT_ERROR | 路径选出多个值，无法交付单个整数 |
| SYNTAX_ERROR | `[?…]` 在路径分析时失败。先取数组元素，再按上例过滤 |
| TYPE_MISMATCH | JSON_VALUE 的返回类型不能这样指定为数组，改查子文档 |

ON EMPTY 处理没有匹配，ON ERROR 处理适用的求值错误。路径语法、类型检查不通过时，不能靠后加默认值完成查询。

## 普通函数与 Variant

JSON 值和包含相同字样的 VARCHAR 是两种类型。可用 typeof 检查结果，用 json_format 查看实际引号。以下普通函数没有 SQL/JSON 路径参数。

### `json_parse`

<!-- doc:function -->

`json_parse(varchar(x)) → json`

读取一份完整的 JSON 文档，不能将非法文本变成字符串。允许忽略解析错误时用 TRY 包住本次调用。

`SELECT TRY(json_parse('bad')) IS NULL` 得到 `true`。

### `json_format`

<!-- doc:function -->

`json_format(json) → varchar`

把 JSON 值序列化为文本。对于 JSON null 得到四个字符，SQL NULL 则仍然为 NULL。

`SELECT json_format(json_parse('null'))` 得到 `"null"`。

### `json_scalar`

<!-- doc:function -->

`json_scalar(bigint) → json`、`json_scalar(boolean) → json`、`json_scalar(char(x)) → json`、`json_scalar(date) → json`、`json_scalar(decimal(p,s)) → json`、`json_scalar(double) → json`、`json_scalar(integer) → json`、`json_scalar(number) → json`、`json_scalar(real) → json`、`json_scalar(smallint) → json`、`json_scalar(time(p)) → json`、`json_scalar(time(p) with time zone) → json`、`json_scalar(timestamp(p)) → json`、`json_scalar(timestamp(p) with time zone) → json`、`json_scalar(tinyint) → json`、`json_scalar(unknown) → json`、`json_scalar(varchar(x)) → json`

把单个 SQL 标量转成 JSON。字符串保留为带引号的字符串，传入 SQL NULL 得到 SQL NULL。日期时间输入要留意文本形式与时区。

`SELECT json_format(json_scalar('hi'))` 得到 `"\"hi\""`。

### `variant_is_null`

<!-- doc:function -->

`variant_is_null(variant) → boolean`

判断 Variant 内部的 null。Variant 列为 SQL NULL 时函数也返回 SQL NULL。可写类型及读取嵌套限制见 [Iceberg Variant](../connectors/iceberg/variant.md)。

`SELECT variant_is_null(CAST(json_parse('null') AS VARIANT)),variant_is_null(CAST(NULL AS VARIANT))` 得到 `[true,null]`。

## SQL/JSON 取值对照

以下是语法结构。路径从 `$` 开始，`.a` 取成员，`[0]` 取第一项，`[*]` 选取所有数组项。这里的数组路径从零开始。`lax` 可以在成员缺失时得到空序列，`strict` 路径缺成员可触发结构错误。

| 需要的结果 | 写法 | 处理选择 |
|---|---|---|
| 是否有路径匹配 | `JSON_EXISTS(input, path)` | 即使项目是 JSON null 也算匹配。错误可选 TRUE、FALSE、UNKNOWN 或 ERROR ON ERROR |
| 一个 SQL 值 | `JSON_VALUE(input, path RETURNING type)` | 默认取文本。零项用 ON EMPTY，多个结果、结构错误或类型转换失败用 ON ERROR。两处可选 NULL、ERROR 或 DEFAULT 值 |
| JSON 子文档 | `JSON_QUERY(input, path)` | 多项可用 WITH ARRAY WRAPPER，单个字符串可用 OMIT QUOTES ON SCALAR STRING。注意返回的是序列化结果 |

```sql
SELECT json_exists('{"a":null}', 'lax $.a'),
       json_value('{"a":null}', 'lax $.a' DEFAULT 'missing' ON EMPTY),
       json_query('{"a":null}', 'lax $.a'),
       json_value('{}', 'lax $.a' DEFAULT 'missing' ON EMPTY);
SELECT json_value('{}', 'strict $.a' DEFAULT 'err' ON ERROR),
       json_exists('bad', 'lax $.a' UNKNOWN ON ERROR);
SELECT json_query('{"a":[1,2]}', 'lax $.a[*]' WITH ARRAY WRAPPER),
       json_query('{"a":"s"}', 'lax $.a' OMIT QUOTES ON SCALAR STRING);
```

第一条依次是 true、SQL NULL、文本 `null` 和 `missing`。第二条分别得到 err 和 SQL NULL。第三条为文本 `[1,2]` 和 `s`，后者不带 JSON 引号。用不同标记分别统计缺值与错误时，要避免标记与真实数据重合。

### 构造对象和数组

`JSON_OBJECT` 的每个成员有键和值，`JSON_ARRAY` 的元素按给定顺序排列。需要保留占位时显式写 NULL ON NULL，省略成员或数组项时用 ABSENT ON NULL。

```sql
SELECT json_object('id': 1, 'v': NULL ABSENT ON NULL),
       json_array(1, NULL, 2 NULL ON NULL);
```

结果分别是 `{"id":1}` 和 `[1,null,2]`。后一项若删去 NULL ON NULL 就只剩两个元素，原第 3 项的路径下标也随之变化。

### 把文档展开成行

`JSON_TABLE` 先用一条路径选出若干项，每项成为一行，再为每行计算各列。列可以是标量、`FORMAT JSON` 子文档，或从 1 开始的行号。省略列的 PATH 时，按列名取成员。未加双引号的列名按大写匹配。

```sql
SELECT o.id, jt.n, jt.sku, jt.qty, jt.tags
FROM (VALUES (1, '[{"sku":"a","qty":2,"tags":["x"]},{"sku":"b"}]'), (2, '[]')) AS o(id, doc)
LEFT JOIN JSON_TABLE(o.doc, 'lax $[*]' COLUMNS (
    n FOR ORDINALITY,
    sku VARCHAR PATH 'lax $.sku',
    qty INTEGER PATH 'lax $.qty' DEFAULT 0 ON EMPTY,
    tags VARCHAR FORMAT JSON PATH 'lax $.tags')) AS jt ON TRUE
ORDER BY 1, 2;
```

订单 1 得到两行，第二行的 qty 为 0，tags 为 SQL NULL。订单 2 没有明细，LEFT JOIN 仍保留一行，jt 的各列都为 NULL，qty 也不会变成 0。

- 文档无法解析或根路径出错时，默认不产生行。在列定义之后写 `ERROR ON ERROR` 可以改为报错，这也会成为各列省略 ON ERROR 时的处理方式。
- 与 `JSON_TABLE` 连接时，条件只能写 `ON TRUE`，其他筛选放到 WHERE。RIGHT JOIN 和 FULL JOIN 中不能引用左侧的列。
- 没有被查询读取的列不会计算。只写 `count(*)` 时，某列的 `ERROR ON ERROR` 不会触发。需要校验转换时，请在查询中读取该列。

一项里还有明细数组时，用 `NESTED PATH` 再展开一层。多个 `NESTED PATH` 各自列出自己的明细，不会两两配对：

```sql
SELECT id, i, x, j, y
FROM JSON_TABLE('[{"id":7,"a":[1,2],"b":[3]},{"id":8}]', 'lax $[*]' COLUMNS (
    id INTEGER PATH 'lax $.id',
    NESTED PATH 'lax $.a[*]' COLUMNS (i FOR ORDINALITY, x INTEGER PATH 'lax $'),
    NESTED PATH 'lax $.b[*]' COLUMNS (j FOR ORDINALITY, y INTEGER PATH 'lax $'))) AS jt
ORDER BY id, i NULLS LAST, j;
```

订单 7 得到三行，前两行来自 a，第三行来自 b。每行只填写自己那一支的列，另一支的列和行号为 NULL。订单 8 两个数组都没有，仍保留一行。

- `NESTED PATH` 可以继续嵌套。子路径从父项开始取值，不能使用 `PASSING` 的变量。
- 整次调用中的列名和路径名不能重复，包括各层嵌套中的名字。
- 子路径出错时，默认只有这条路径不产生行。`ERROR ON ERROR` 对所有路径生效。

用 `PLAN` 改变组合方式。`INNER` 去掉没有明细的项，`CROSS` 让两组明细两两配对：

```sql
SELECT id, x, y
FROM JSON_TABLE('[{"id":7,"a":[1,2],"b":[3,4]},{"id":8}]', 'lax $[*]' AS r COLUMNS (
    id INTEGER PATH 'lax $.id',
    NESTED PATH 'lax $.a[*]' AS a COLUMNS (x INTEGER PATH 'lax $'),
    NESTED PATH 'lax $.b[*]' AS b COLUMNS (y INTEGER PATH 'lax $'))
    PLAN (r INNER (a CROSS b))) AS jt
ORDER BY x, y;
```

订单 7 得到四行，订单 8 没有明细，不出现在结果中。

| 写法 | 含义 |
|---|---|
| 省略 `PLAN` | 每层都是 OUTER 和 UNION |
| `PLAN DEFAULT (INNER, CROSS)` | 所有层使用同一组合，可以只写一项。嵌套路径都要有名称 |
| `PLAN (r OUTER (a CROSS b))` | 逐层指定。根路径和嵌套路径都要有名称，并且各出现一次 |

`CROSS` 从左到右求值，遇到没有行的一侧就停止。使用 `ERROR ON ERROR` 时，调换两侧可能改变是否报错。

将明细转换为数组前先保留错误来源，再看[订单展开行数](collections.md#一张订单应当展开几行)。

## JSON 文档和数组函数

首个参数可以是 JSON 值或保存 JSON 文档的 VARCHAR。路径参数使用 JsonPath，数组下标从零开始。

### `is_json_scalar`

<!-- doc:function -->

判断顶层值是否为标量。例如 `is_json_scalar('17')` 得到 true，`is_json_scalar('[17]')` 得到 false。

### `json_array_contains`

<!-- doc:function -->

按元素类型查找布尔值、整数、浮点数或字符串。例如 `json_array_contains('[1,"x"]', 'x')` 得到 true。

### `json_array_get`

<!-- doc:function -->

按下标取数组元素并返回 JSON，负下标从末尾计数。`json_format(json_array_get('[17,33]', -1))` 得到文本 `33`。下标越界时返回 SQL NULL。

### `json_array_length`

<!-- doc:function -->

返回顶层数组的元素个数。`json_array_length('[1,[2,3]]')` 得到 2。

### `json_extract`

<!-- doc:function -->

从 VARCHAR 文档或 JSON 值中提取一个完整的 JSON 值，路径使用传统 JsonPath 语法。对象中同名字段取第一次出现的值。找不到路径、输入为 SQL NULL 或读取目标所需的内容损坏时返回 SQL NULL。命中 JSON null 时，`json_format` 返回文本 `null`。路径本身不合法时，转换会报错。

```sql
SELECT json_format(json_extract('{"items":["A",null]}', '$.items')),
       json_format(json_extract('{"items":["A",null]}', '$.items[0]')),
       json_extract('{"coupon":null}', '$.coupon') IS NULL;
```

结果依次为 `["A",null]`、`"A"` 和 false。若需要不带引号的文本 A，使用 `json_extract_scalar`。

直接从文本提取小数按 DOUBLE 输出，已解析的 JSON 值保留节点表示。例如 `10.0100` 直接提取得 `10.01`，先 `json_parse` 再提取得 `10.0100`。超过 1000 位的整数可能按 NUMBER 精度舍入。上游函数已丢失数字来源时，显示的小数位数可能与 Trino 484 不同。

### `json_extract_scalar`

<!-- doc:function -->

取路径所指的标量，字符串去掉外层引号，数字和布尔值返回文本。`json_extract_scalar('{"a":[7]}', '$.a[0]')` 得到文本 `7`。输入 JSON 时返回 VARCHAR，输入 VARCHAR(x) 时返回 VARCHAR(x)。可用[同一文档的两种输入](../migration/results.md#json_extract-和-json_extract_scalar)核对列类型。直接传未定型的 `NULL` 会因重载不明确而报 `AMBIGUOUS_FUNCTION_CALL`，可写 `CAST(NULL AS JSON)`。

| 检查 | 结果 |
|---|---|
| `json_extract_scalar('{}', '$.a')` | 缺少成员，返回 SQL NULL。选中 JSON null、数组或对象时也返回 SQL NULL |
| `json_extract_scalar('not json', '$.a')` | 读取原文时遇到无效标记，返回 SQL NULL。取到标量即可停止，不检查未读取的后缀 |
| `json_extract_scalar(json_parse('not json'), '$.a')` | `json_parse` 已经失败。可先用 `TRY(json_parse(j))` 标记坏输入 |
| `json_extract_scalar('[1]', CAST('bad' AS JsonPath))` | 路径非法，返回 `INVALID_FUNCTION_ARGUMENT` |

这里的路径从 `$` 开始，无需 SQL/JSON 的 `lax` 或 `strict` 前缀。需要保留 JSON 类型时使用 [json_extract](#json_extract)。需要 SQL/JSON 路径和包装选项时参见 [JSON_QUERY](#存在性标量与子文档)。

### `json_size`

<!-- doc:function -->

返回指定路径下的数组元素数或对象成员数，标量的大小为零。`json_size('{"a":[7,8]}', '$.a')` 得到 2。
