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

# EXPLAIN ANALYZE

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

运行查询并读取实际统计。

## 语法

```text
EXPLAIN ANALYZE [ VERBOSE ] query
```

只用可执行的查询体。会真正读取数据、占用资源并可能失败。输出列 `Explain String` 含计划和执行用时、行数和 Profile。VERBOSE 可以请求更多细节，具体字段依当前版本。

## 示例

使用独占的 Iceberg REST Schema `lake.demo_shop`，将名称替换为本次专用值。先在当前连接执行 `USE lake.demo_shop`，用 `CREATE TABLE sales (id INTEGER, total DOUBLE)` 建表并执行 `INSERT INTO sales VALUES (1, 5.0), (2, NULL)`。

```sql
EXPLAIN ANALYZE SELECT sum(id) FROM lake.demo_shop.sales;
```

`Rows: 1` 是聚合输出的行数。直接运行 SELECT 得到 3，输入是两行。任务并行时各任务时间求和不能当作墙上时间。

## 相关操作

[普通计划](explain.md) · [收集统计](analyze.md)
