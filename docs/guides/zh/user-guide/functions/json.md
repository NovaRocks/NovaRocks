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

第一条得到 true、整数 1 和文本 `[1,2]`。第二条用 absent 表示没有匹配，用 −1 标记转换出错。默认值要避开业务值范围。迁移 `json_extract_scalar` 时可从 `JSON_VALUE` 开始，复核路径和错误处理，原函数名当前返回 `FUNCTION_NOT_FOUND`。

## 构造与空值

`JSON_OBJECT` 用键值对构造对象。`JSON_ARRAY` 在下面的默认写法中跳过 SQL NULL。JSON 内部的 null、SQL NULL 和解析失败应分别计数。

```sql
SELECT json_object('id': 7, 'name': 'sh'), json_array(1, NULL, 2);
SELECT TRY(json_parse('bad')) IS NULL, json_format(json_parse('null')),
       json_parse('null') IS NULL;
SELECT variant_is_null(CAST(NULL AS VARIANT));
```

得到对象 `{"id":7,"name":"sh"}` 和数组 `[1,2]`。第二条依次为 true、文本 `null` 和 false。最后一条把 SQL NULL 传给 `variant_is_null`，结果仍为 SQL NULL。判断列本身缺失要用 `IS NULL`，检测 Variant 内的空值再用 `variant_is_null`。
