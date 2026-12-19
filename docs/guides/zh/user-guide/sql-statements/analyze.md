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

# ANALYZE

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

收集并发布表统计。

## 语法

```text
ANALYZE table_name [ WITH (columns = ARRAY['column', ...]) ]
```

需可读取数据且可发布统计的 Iceberg 表。省略 columns 时按支持范围收集，显式列名能缩小目标。它会运行计算，可能写统计文件和提交元数据。空表无统计产物时无需发布文件。

## 示例

使用独占的 Iceberg REST Schema `lake.demo_shop`，将名称替换为本次专用值。先在当前连接执行 `USE lake.demo_shop`，用 `CREATE TABLE sales (id INTEGER, total DOUBLE)` 建表并执行 `INSERT INTO sales VALUES (1, 5.0), (2, NULL)`。

```sql
ANALYZE lake.demo_shop.sales WITH (columns = ARRAY['id']);
SHOW STATS FOR lake.demo_shop.sales;
```

本次 ANALYZE 的 `rows` 为 NULL。回查表级行数 2 和 id 的范围。已有统计可能与新值相同，不能据此断言命令没运行或只扫描零行。

## 相关操作

[SHOW STATS](show-stats.md) · [EXPLAIN ANALYZE](explain-analyze.md)
