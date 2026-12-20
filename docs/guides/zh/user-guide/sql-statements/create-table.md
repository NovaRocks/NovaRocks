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

# CREATE TABLE

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

按列定义建一张空表，也可以只复制已有表的列。要在建表时保存查询结果，使用 [CTAS](create-table-as.md)。

[普通表 WITH 属性](../connectors/iceberg/table-property-index.md)按名称列出类型、默认值和受限项。

## 语法

```text
CREATE TABLE [ IF NOT EXISTS ] table_name (
    column_name type [ NOT NULL ] [ DEFAULT value ] [ COMMENT 'text' ] [, ...]
) [ COMMENT 'text' ] [ WITH (property = value [, ...]) ]

CREATE TABLE [ IF NOT EXISTS ] table_name
    (LIKE source_table [ EXCLUDING PROPERTIES ]) [ WITH (property = value [, ...]) ]
```

## 选择定义方式

| 方式 | 列从哪里来 | 有没有初始数据 | 属性从哪里来 |
|---|---|---|---|
| 显式列 | 逐列给出 SQL 类型和约束 | 空 | 目标 Catalog 的默认值以及 WITH |
| LIKE | 从一张已有表取得列定义 | 空 | 使用目标表设置。不会继承源表的全部属性 |
| AS 查询 | 按查询输出的名称和类型 | 写入查询结果 | 目标默认值以及 AS 前的 WITH |

`LIKE` 必须独占表元素。追加一列、给出多个来源或要求 `INCLUDING PROPERTIES` 均会被拒绝。可先明确建表，再按需要 [ALTER TABLE](alter-table.md)。`OR REPLACE` 不支持。`IF NOT EXISTS` 在发现目标已存在时可能直接结束，遗漏的列或非法 LIKE 组合不会因此得到验证。

格式版本决定可用能力。这里指定 3，列默认值请先核对[字面量、空值及历史数据](../connectors/iceberg/default-values.md)。有分区和排序要求时在建表前确认[转换与字段](../connectors/iceberg/partitioning.md)。

## 示例

使用可写 Iceberg REST Catalog `lake`。先建[独占 Schema](create-schema.md)，将 `demo_shop` 换成本次专用名称。

```sql
CREATE TABLE lake.demo_shop.sales (id INTEGER, amount INTEGER)
WITH (format_version = 3);
INSERT INTO lake.demo_shop.sales VALUES (1,100),(2,200);
CREATE TABLE lake.demo_shop.sales_copy (LIKE lake.demo_shop.sales);
SHOW CREATE TABLE lake.demo_shop.sales_copy;
SELECT count(*) FROM lake.demo_shop.sales_copy;
```

副本有 id、amount 两个 INTEGER 列，行数为 0。在此示例的 REST 默认配置中副本格式版本为 2。若目标也要使用 V3，显式写 `(LIKE lake.demo_shop.sales EXCLUDING PROPERTIES) WITH (format_version = 3)`。检查 SHOW CREATE 返回的实际定义后，再写入或清理。

以新表名试验 `(LIKE lake.demo_shop.sales, extra INTEGER)` 和 `(LIKE lake.demo_shop.sales INCLUDING PROPERTIES)` 都得到 `NOT_SUPPORTED`。如需复制数据，单独执行 INSERT 或直接用 CTAS。

## 相关操作

[列类型](../connectors/iceberg/data-types.md) · [DROP TABLE](drop-table.md)
