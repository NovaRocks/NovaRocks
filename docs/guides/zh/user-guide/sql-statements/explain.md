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

# EXPLAIN

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

查看计划并保留原数据。

## 语法

```text
EXPLAIN [ ( TYPE { LOGICAL | DISTRIBUTED } [, FORMAT TEXT ] ) ] query
```

单列 `Explain String` 逐行返回计划。可单独写 FORMAT TEXT。支持范围取决于目标语句，TYPE IO、VALIDATE 和 FORMAT JSON、GRAPHVIZ 不可用。规划可访问元数据，普通查询不执行数据扫描。

## 示例

使用独占的 Iceberg REST Schema `lake.demo_shop`，将名称替换为本次专用值。先在当前连接执行 `USE lake.demo_shop`，用 `CREATE TABLE sales (id INTEGER, total DOUBLE)` 建表并执行 `INSERT INTO sales VALUES (1, 5.0), (2, NULL)`。

```sql
EXPLAIN (TYPE LOGICAL, FORMAT TEXT) SELECT sum(id) FROM lake.demo_shop.sales;
```

寻找 SCAN、聚合和数据汇合。不要把行号当作时间或把扫描节点当成真实读取量。

## 相关操作

[执行并测量](explain-analyze.md)
