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

# VALUES

[语句索引](README.md) · [SELECT](select.md) · [子查询与集合运算](query-forms.md)

用一组表达式直接构造多行结果。可独立运行、作为 FROM 中的关系、参与集合运算或给 INSERT 提供数据。无需预建表。

```text
VALUES expression [, ...]
VALUES (expression [, ...]) [, ...]
```

### 列数与类型

每行提供相同列数，同一位置需要[公共类型](../sql-language/conversion.md)。一般把 NULL 显式转成目标类型，特别是整列都为空时。在 FROM 中给结果起表名和列名，更便于引用。列名不会改变列的匹配顺序。

```sql
VALUES (1,'apple'), (2,NULL) ORDER BY 1;
VALUES 3,1,2 ORDER BY 1 OFFSET 1 ROW LIMIT 1;
VALUES 1,1,NULL UNION VALUES 1,NULL ORDER BY 1 NULLS LAST;
```

第一条依次输出 `(1,'apple')`、`(2,NULL)`，类型为 INTEGER 和 VARCHAR(5)。第二条排序后跳过 1，取到 2。最后一条去重后只剩 1 和 NULL。需要稳定顺序时显式排序。

### 失败时检查哪一列

`VALUES 1,'a'` 将两种不兼容的值放进同一列，返回 `TYPE_MISMATCH`。`VALUES (1,2),(3)` 少给一个值，当前会出现 `GENERIC_INTERNAL_ERROR`。若业务允许该字段缺失，显式补上正确类型的 NULL。写入前还应核对目标列是否允许 NULL。
