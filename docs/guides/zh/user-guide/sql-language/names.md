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

# 标识符、限定名和保留字

[SQL 语言](README.md) · [字面量](types.md) · [元数据查询](../sql-statements/metadata.md)

## 给名字加引号

普通名字用字母开头，后续使用字母、数字或下划线，避开下列保留字。名字含空格、句点或需要保留特殊字符时，用双引号将**每一段**括起来。双引号写两次表示名字中的一个双引号。字符串则用单引号。双连字符注释到行末，斜线星号可在表达式之间插入注释。

```sql
SELECT A, "a", "a.b", "order" FROM (VALUES (1,2,3)) t(a,"a.b","order");
SELECT 'a''b', /* unit */ "a""b" FROM (VALUES 1) t("a""b") -- note
;
```

第一条得到 1、1、2、3。这里 `A` 和 `"a"` 都指向第一列，`"a.b"` 是完整的列名。第二条得到 `a'b` 和 1。将第一条中的 `"order"` 直接用作未加引号的别名，如 `SELECT 1 AS order`，会在解析时遇到 `SYNTAX_ERROR`。

## 函数名

函数名不区分大小写，加不加双引号都指向同一个函数。所有内置函数也可以写成 `system.builtin.函数名`，每一段同样可以加引号。

```sql
SELECT "Sum"("x"), system.builtin.sum(x), "System"."Builtin"."SUM"(x) FROM (VALUES 1, 2) t(x);
```

三列都是 3。`"system.builtin.sum"(x)` 是一个带句点的名字，不是限定名，会遇到 `FUNCTION_NOT_FOUND`。

`ROW(…)`、`GROUPING(…)`、`EXTRACT(…)`、`JSON_VALUE(…)` 和 `JSON_EXISTS(…)` 等写法是语法。给这些单词加上引号后，它们只是普通函数名，没有同名函数时报 `FUNCTION_NOT_FOUND`。`MATCH_RECOGNIZE` 中的 `FIRST`、`CLASSIFIER` 等行模式函数也只能不加引号使用。`IF`、`NULLIF`、`COALESCE`、`TRY` 和 `FORMAT` 可以加引号，但不能加 `system.builtin` 前缀。

## 名字从哪里取得

| 引用 | 需要什么上下文 |
|---|---|
| `lake.shop.sales` | 显式给出 Catalog、Schema 和对象。用这种形式排除不同客户端默认值的影响 |
| `shop.sales` | 从会话取得 Catalog |
| `sales` | 先检查当前查询可见的同名 WITH 关系，再查当前 Catalog 和 Schema |
| `s.amount` | 从当前作用域找限定名 s。给表起别名后使用该别名 |
| `lake.shop."sales$files"` | 最后一段包含元数据表后缀，见 [Iceberg 元数据](../connectors/iceberg/metadata-tables.md) |

建立新连接后可先查 `SELECT current_catalog, current_schema`。在同一连接执行 `USE lake.shop` 才能复用这里选定的默认位置。手动发 HTTP 请求要带回[会话头](../clients/http.md)。创建视图、跨 Catalog 查询和清理对象时优先写全名字。

## 同名列的风险

```sql
SELECT a.id AS left_id, b.id AS right_id
FROM (VALUES 1) a(id) CROSS JOIN (VALUES 2) b(id);
```

两列分别为 1、2。不要依赖服务器总会拒绝歧义。当前版本在 `SELECT id FROM (VALUES 1) a(id), (VALUES 2) b(id)` 中返回 1，交换左右输入后得到 2。这个结果不能作为选择列的规则。明确写限定名并给输出列不同的名字。对一个复杂计算的结果再做筛选时，先用子查询或 WITH 给它建立明确的作用域。

## 保留字

以下单词不论大小写，在需要普通标识符的位置使用时都应加双引号。清单来自[解析器的关键字分类](../../../../../novarocks/sql/parser/src/keyword.rs)。非保留关键字也可能在特定语法位置引入子句。

```text
ALTER AND AS AUTO BETWEEN BY CASE CAST
CONSTRAINT CREATE CROSS CUBE CURRENT_CATALOG CURRENT_DATE CURRENT_PATH CURRENT_ROLE
CURRENT_SCHEMA CURRENT_TIME CURRENT_TIMESTAMP CURRENT_USER DEALLOCATE DELETE DESCRIBE DISTINCT
DROP ELSE END ESCAPE EXCEPT EXISTS EXTRACT FALSE
FOR FROM FULL GROUP GROUPING HAVING IN INNER
INSERT INTERSECT INTO IS JOIN JSON_ARRAY JSON_EXISTS JSON_OBJECT
JSON_QUERY JSON_SERIALIZE JSON_TABLE JSON_VALUE LEFT LIKE LISTAGG LOCALTIME
LOCALTIMESTAMP NATURAL NORMALIZE NOT NULL ON OR ORDER
OUTER OVERLAPS PREPARE RECURSIVE RIGHT ROLLUP SELECT SKIP
TABLE THEN TRIM TRUE UESCAPE UNION UNNEST USING
VALUES WHEN WHERE WITH
```
