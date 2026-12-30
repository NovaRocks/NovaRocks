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
CREATE [ OR REPLACE ] TABLE [ IF NOT EXISTS ] table_name (
    table_element [, ...]
) [ COMMENT 'text' ] [ WITH (property = value [, ...]) ]

table_element = column_name type [ DEFAULT value ] [ NOT NULL ] [ COMMENT 'text' ]
              | LIKE source_table [ INCLUDING PROPERTIES | EXCLUDING PROPERTIES ]
```

## 选择定义方式

| 方式 | 列从哪里来 | 有没有初始数据 | 属性从哪里来 |
|---|---|---|---|
| 显式列 | 逐列给出 SQL 类型和约束 | 空 | 目标 Catalog 的默认值以及 WITH |
| LIKE | 按书写顺序展开来源列，可以和显式列混排 | 空 | 默认仅复制列。最多一个来源可写 INCLUDING PROPERTIES |
| AS 查询 | 按查询输出确定类型，可指定列名 | 默认写入查询结果，WITH NO DATA 只建表 | 目标默认值以及 AS 前的 WITH |

`LIKE` 保留列的类型、可空性、默认值和注释。展开后的列名不能重复。需要来源列的读取权限。跨 Catalog 只能复制列。同一 Catalog 使用 `INCLUDING PROPERTIES` 还需查看来源定义的权限，目标显式设置优先。注意 `location` 也可能随属性继承。要为普通新表指定独立的空目录，避免误用已有数据的位置。

`IF NOT EXISTS` 在发现目标已存在时可以直接结束，不核对已有定义。它不能与 `OR REPLACE` 同用。在 Iceberg REST 目录中，`OR REPLACE` 替换已有 V2 或 V3 表时，保留 UUID 和位置，将当前内容切换到空快照。替换 V3 表时须指定或继承 `format_version = 3`，否则默认值 2 会触发降级错误。需要保留或变换行时请使用[查询替换](create-table-as.md#用查询替换已有表)。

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

如需在开头记录来源、末尾加备注，可以写成

```sql
CREATE TABLE lake.demo_shop.sales_notes (
    origin VARCHAR,
    LIKE lake.demo_shop.sales,
    note VARCHAR
);
```

新表的列依次是 `origin, id, amount, note`，没有复制销售记录。

## 相关操作

[列类型](../connectors/iceberg/data-types.md) · [DROP TABLE](drop-table.md)
