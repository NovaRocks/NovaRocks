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

# 聚合函数

[函数与运算符](README.md) · [签名索引](index.md#c)

## 行数和非空值数

```sql
SELECT count(*), count(x) FROM (VALUES (1), (NULL)) AS t(x);
```

输入有两行。第一行的 `x` 是 1，第二行的 `x` 是 NULL。`count(*)` 数两行，`count(x)` 只数第一个值，结果为 `2, 1`。
要按地区分别统计，在选择列表中增加地区列，并用 `GROUP BY` 按地区分组。可在[第一张表](../getting-started/first-iceberg-table.md)上尝试。

## 没有可加的值

```sql
SELECT sum(x), count(x) FROM (VALUES (CAST(NULL AS integer))) AS t(x);
```

结果为 `NULL, 0`。本例只有一行，且值为 NULL。求和没有数值输入，非空值个数为零。业务明确把缺失金额记为零时，才使用 `coalesce(sum(x), 0)`。

要同时看到每笔金额与累计值，使用[窗口函数](window.md)。
