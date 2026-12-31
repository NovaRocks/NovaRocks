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

# SHOW STATS

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

区分列统计和全表行数。

查询受行过滤或列掩码影响时，显示规划后的输出估计。没有估计的字段为 NULL。不要将估计值当作精确计数。 参见[行过滤与列掩码](../security/access.md#行过滤与列掩码)。

在 Iceberg REST 表上执行 [drop_extended_stats](../connectors/iceberg/procedures.md#drop_extended_stats) 后，依赖扩展统计的去重值估计可能变为 NULL。仍可从数据文件得到行数、上下界等信息。按需重新 ANALYZE。

## 语法

```text
SHOW STATS FOR table_name
```

只接受表目标，`FOR (SELECT …)` 返回 NOT_SUPPORTED。`column_name` 为空的行给出 `row_count`。列行给出 `data_size`、`distinct_values_count`、`nulls_fraction`、`low_value`、`high_value`。上下界以字符串显示，未知项为 NULL，统计量可能来自估计。

`distinct_values_count` 取每列最近一次登记的值，可能早于最近的写入。行数、空值数和上下界的原始数据来自当前快照，但显示的 `nulls_fraction` 和上下界会按不同值数调整。旧值与当前数据不符时，这几项也会不准，执行 [ANALYZE](analyze.md) 更新。

## 示例

使用独占的 Iceberg REST Schema `lake.demo_shop`，将名称替换为本次专用值。先在当前连接执行 `USE lake.demo_shop`，用 `CREATE TABLE sales (id INTEGER, total DOUBLE)` 建表并执行 `INSERT INTO sales VALUES (1, 5.0), (2, NULL)`。

```sql
SHOW STATS FOR lake.demo_shop.sales;
```

本例全表行数为 2，total 的空值比例为 0.5，id 上下界为 1 和 2。不要用统计信息代替要求准确的 COUNT。

## 相关操作

[ANALYZE](analyze.md)
