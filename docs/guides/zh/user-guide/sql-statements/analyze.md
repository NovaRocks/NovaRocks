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

采集覆盖原表。行过滤和列掩码会影响 SHOW STATS 展示的估计。 参见[行过滤与列掩码](../security/access.md#行过滤与列掩码)。

## 语法

```text
ANALYZE table_name [ WITH (columns = ARRAY['column', ...]) ]
```

需可读取数据且可发布统计的 Iceberg 表。省略 columns 时按支持范围收集，显式列名能缩小目标。它会运行计算，可能写统计文件和提交元数据。没有快照时不登记文件。已有快照且生成了合格的统计时，零行结果也会发布到被测快照。普通表上的显式 ANALYZE 独立于统计读取和随写收集开关。最终位置为 S3 Tables 表桶根的表不支持 ANALYZE。

指定 `columns` 时，其他列保留原来的不同值数（NDV）。写入之后，查询继续使用每列最近一次的 NDV，INSERT 也会接着更新它。以下情况需要重新执行 ANALYZE。

- 删除或更新了大量数据。旧 NDV 不会随删除减少。
- 新增了列。没有统计过的列不随 INSERT 更新，改完表就可以执行，无需先写入。已有的行按列的默认值统计，没有默认值时按 NULL 统计，NDV 为 0。
- 把 INTEGER 改为 BIGINT，或把 REAL 改为 DOUBLE。旧 NDV 会继续合并，但改类型之前写过的数值再次写入时会被重复计数，NDV 可能偏高。增大 DECIMAL 的精度没有这个问题。

表正在持续写入时，结果可能用不上。ANALYZE 统计的是它开始时的快照，期间提交的 INSERT 若已发布更新的 NDV，查询会用后者。可以错开写入时间，或在写入会话中关闭 [`collect_extended_statistics_on_write`](../configuration/session-usage.md#collect_extended_statistics_on_write)，测量结束再恢复。只改 ANALYZE 所在的会话无法控制其他写入者。

旧统计文件缺失或损坏时，指定 `columns` 的 ANALYZE 会失败并给出文件路径，表和原有统计不变。改用不带 `columns` 的 ANALYZE 重新统计。

## 示例

使用独占的 Iceberg REST Schema `lake.demo_shop`，将名称替换为本次专用值。先在当前连接执行 `USE lake.demo_shop`，用 `CREATE TABLE sales (id INTEGER, total DOUBLE)` 建表并执行 `INSERT INTO sales VALUES (1, 5.0), (2, NULL)`。

```sql
ANALYZE lake.demo_shop.sales WITH (columns = ARRAY['id']);
SHOW STATS FOR lake.demo_shop.sales;
```

本次 ANALYZE 的 `rows` 为 NULL。回查表级行数 2 和 id 的范围。已有统计可能与新值相同，不能据此断言命令没运行或只扫描零行。

## 相关操作

[SHOW STATS](show-stats.md) · [EXPLAIN ANALYZE](explain-analyze.md)
