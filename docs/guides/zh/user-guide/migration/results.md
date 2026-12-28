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

# 用同一批输入核验值、行数与类型

[差异索引](compatibility.md) · [类型](../sql-language/types.md) · [函数](../functions/README.md)

本页 SQL 无需数据湖。源端语义参照 [Trino 484 SELECT](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/sql/select.md) 等同版材料。下面给出目标端预期。每次比较同时保存列类型、行数、空值和顺序。预期失败的原写法单独运行，避免打断其余示例。

## 先确定哪几行会入选

<!-- example:topn-default -->

```sql
SELECT x FROM (VALUES 3, NULL, 1) AS t(x) ORDER BY x LIMIT 2;
```

<!-- example:topn-last -->

```sql
SELECT x FROM (VALUES 3, NULL, 1) AS t(x) ORDER BY x ASC NULLS LAST LIMIT 2;
```

<!-- example:topn-descending -->

```sql
SELECT x FROM (VALUES 3, NULL, 1) AS t(x) ORDER BY x DESC LIMIT 2;
```

三条都返回两行 INTEGER。前两条依次选中 1 和 3，第三条选中 3 和 1。省略空值位置与显式写 `NULLS LAST` 相同。要选中 NULL 和 1，使用 `ORDER BY x NULLS FIRST LIMIT 2`。只对比行数无法发现入选值变化。

原意若是 `ORDER BY x NULLS LAST FETCH FIRST 2 ROWS WITH TIES`，目标返回 `NOT_SUPPORTED`。以下先给分值排位，再选出排位不大于 2 的所有行。

```sql
WITH t(id,x) AS (VALUES (1,10),(2,20),(3,20),(4,NULL)),
z AS (SELECT id,x,rank() OVER (ORDER BY x NULLS LAST) AS pos FROM t)
SELECT id,x FROM z WHERE pos<=2 ORDER BY x NULLS LAST,id;
```

两个 INTEGER 列，结果是 `(1,10)`、`(2,20)`、`(3,20)`。窗口内增加 id 会拆开并列组，故只在最后显示时用 id 确定顺序。若业务只要恰好两行，才采用带唯一排序键的 LIMIT。

## 重复行不能直接去掉 ALL

```sql
SELECT x FROM (VALUES 1,1,1,NULL) a(x)
INTERSECT SELECT x FROM (VALUES 1,1,NULL) b(x)
ORDER BY x NULLS LAST;
```

本例去重交集只有 1 和 NULL 两行。按源端 ALL 语义，交集取较小次数，应有 1、1、NULL。差集取左边多出的次数，应有一个 1。目标的 `INTERSECT ALL` 和 `EXCEPT ALL` 均返回 `NOT_SUPPORTED`。依赖保留次数时先按完整行分组核对，未实现等价展开就保留原查询路径。

## 量词与空值

`= ANY` 在目标端返回 `NOT_SUPPORTED`。对非相关的单列等值成员判断，显式投影一列再用 IN。

```sql
SELECT 2 IN (SELECT x FROM (VALUES 1,NULL) t(x)),
       1 IN (SELECT x FROM (VALUES 1,NULL) t(x));
SELECT 2 IN (SELECT x FROM (VALUES 1) AS t(x) WHERE FALSE);
```

第一条是一个 BOOLEAN 二元组 `(NULL,true)`。没有匹配且候选中有未知值时不能返回 false。第二条空集返回 false。本版直接执行 `SELECT 2 IN (VALUES 1, NULL)` 得到 `GENERIC_INTERNAL_ERROR`，保留投影形式。不能套用到 `> ALL` 或依赖外层行的子查询。

## 窗口与数组序号

```sql
SELECT v,sum(CASE WHEN v>1 THEN v END) OVER () AS total
FROM (VALUES 1,2) t(v) ORDER BY v;
SELECT id,x,ord FROM (VALUES (1,ARRAY[3,1,3])) AS t(id,a)
CROSS JOIN UNNEST(a,sequence(1,cardinality(a))) AS u(x,ord)
ORDER BY id,ord;
```

第一条把条件放进 [sum](../functions/aggregate.md#sum)，结果为 `(1,2)`、`(2,2)`，分别是 INTEGER、BIGINT。`sum(v) FILTER (WHERE v>1) OVER ()` 在 [Trino 484](https://github.com/trinodb/trino/blob/484/core/trino-main/src/main/java/io/trino/sql/analyzer/StatementAnalyzer.java#L4994-L4998) 和 NovaRocks 都返回 `NOT_SUPPORTED`。未入选的行交给 sum 的是 NULL。不能替换为零，否则全不入选时语义改变。普通分组聚合的 FILTER 不受这条窗口限制。

第二条为非空数组显式提供跟元素一一对应的 [sequence](../functions/collections.md#sequence)，结果是 `(1,3,1)`、`(1,1,2)`、`(1,3,3)`。前两列为 INTEGER，序号是 BIGINT。两次出现的 3 位置不同。目标拒绝 `WITH ORDINALITY`。这里仅覆盖长度为正的单数组，空数组会使序列的终点变为 0，不能照搬。涉及多数组填充、空数组或保留左行时重新定义并验证。

## 时间精度

```sql
SELECT cast(timestamp '2024-02-29 23:59:59.999600' as varchar),
       typeof(timestamp '2024-02-29 23:59:59.999600'),
       cast(cast(timestamp '2024-02-29 23:59:59.999600' as timestamp(3)) as varchar);
SELECT typeof(timestamp '2024-01-01 00:00:00.123456789'),
       cast(timestamp '2024-01-01 00:00:00.123456789' as varchar);
```

第一条得到 `2024-02-29 23:59:59.999600`、`timestamp(6)`、`2024-03-01 00:00:00.000`。降精度会舍入，月末记录可能进入下一月。与 [Trino 时间精度规则](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/language/types.md)一致。第二条得到 `timestamp(9)` 和保留九位小数的原值。两条的输出都是 VARCHAR，便于直接检查文本。再分别核对驱动读取的时间列、时区和写入后重新读取的值。字面量能表示九位不能证明目标表也可保留。

## JSON 路径与空值

如果报表要输出整数并区分缺失和转换失败，可用 SQL/JSON 的 `JSON_VALUE`。以下假设业务能区分两个保留的负值。原调用返回文本时，先查[同名提取](#json_extract-和-json_extract_scalar)。

```sql
SELECT k, json_exists(j, 'lax $.a'),
       json_value(j, 'lax $.a' RETURNING INTEGER DEFAULT -1 ON EMPTY DEFAULT -2 ON ERROR)
FROM (VALUES (1,'{"a":7}'),(2,'{"a":null}'),(3,'{}'),(4,'{"a":"x"}'),(5,NULL)) t(k,j)
ORDER BY k;
```

| k，INTEGER | 输入情况 | 是否存在，BOOLEAN | 提取结果，INTEGER |
|---:|---|---|---|
| 1 | 整数 | true | 7 |
| 2 | JSON null | true | NULL |
| 3 | 没有键 | false | −1 |
| 4 | 字符串无法转为整数 | true | −2 |
| 5 | SQL NULL | NULL | NULL |

若原调用者需要字符串、允许任意负数或依赖出错即失败，就不能使用这两个默认值。按[路径与类型](../functions/json.md#sqljson-取值对照)重新选择返回类型和错误策略。

### `json_extract` 和 `json_extract_scalar`

[Trino 484](https://github.com/trinodb/trino/blob/484/docs/src/main/sphinx/functions/json.md) 的 `json_extract_scalar` 取单个标量。目标端保留同名调用。对同一份文档，分别传入原文和已经解析的 JSON。

<!-- example:json-scalar -->

```sql
SELECT json_extract_scalar(j, '$.a[1]') AS from_text,
       json_extract_scalar(json_parse(j), '$.a[1]') AS from_json,
       json_extract_scalar(j, '$.absent') AS missing
FROM (VALUES '{"a":[1,2]}') AS t(j);
```

前两列都是文本 `2`，依次为 VARCHAR(11)、VARCHAR。第三列为 VARCHAR(11) 的 SQL NULL。把路径换成 `$.a` 选中了数组，标量提取同样返回 NULL。错误的路径和坏文档要[分别处理](../functions/json.md#json_extract_scalar)。

对上例使用 [json_extract](../functions/json.md#json_extract) 提取 `$.a`，结果是 JSON 数组 `[1,2]`。路径缺失时返回 SQL NULL，选中 JSON null 时保留这个 JSON 值。需要序列化文本时可用 `json_format`。SQL/JSON 用另一套路径规则，需逐项核对包装方式、字符串引号、返回类型和空结果。检查存在性用 `JSON_EXISTS`。沿[八条订单输入](../functions/json.md#订单明细为什么是空的)区分缺失、非法输入和真实的零。
