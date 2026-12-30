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

# CREATE TABLE AS

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

按查询输出生成目标表，通常简称 CTAS。默认写入查询结果。Iceberg REST 的建表可见性取决于[实际位置和创建方式](../connectors/iceberg/lake-publication.md#冲突与重新准备)。

[对照 CTAS 和普通表](../connectors/iceberg/table-properties.md#新表与版本)，核对目标的格式和分区。

## 语法

```text
CREATE [ OR REPLACE ] TABLE [ IF NOT EXISTS ] target [ (column_name [, ...]) ]
    [ COMMENT 'text' ] [ WITH (property = value [, ...]) ] AS query [ WITH [ NO ] DATA ]
```

省略目标列名时使用查询输出名。指定列名时按位置对应，数量必须和查询输出一致，名称不能重复。目标列允许 NULL。Iceberg 将 TINYINT、SMALLINT 映射为 INTEGER，CHAR 映射为 VARCHAR。其他类型须有[受支持的映射](../connectors/iceberg/data-types.md)。

`WITH NO DATA` 仍解析和授权查询、确定输出类型，跳过行装载，返回写入 0 行。普通查询恰好没有返回行时也写入 0 行，但实际执行查询。两种情况都发布空快照。`IF NOT EXISTS` 命中已有目标时跳过来源，不能和 `OR REPLACE` 一起使用。

## 示例

沿用 [CREATE TABLE](create-table.md) 的独占 sales 表和最初两行数据。各页独立操作，重复试验前恢复初始状态。

```sql
CREATE TABLE lake.demo_shop.inventory AS SELECT id,amount FROM lake.demo_shop.sales;
INSERT INTO lake.demo_shop.sales VALUES (3,300);
SELECT count(*),sum(amount) FROM lake.demo_shop.inventory;
SELECT count(*),sum(amount) FROM lake.demo_shop.sales;
```

CTAS 写入 2 行。两次查询分别得到 (2,300)、(3,600)。副本不会跟随源表变化。发布结果未知时，暂停重提，按[提交核对](../connectors/iceberg/lake-publication.md#其他操作要看什么)检查原表身份、操作标记与发布快照。用 IF NOT EXISTS 重提无法证明上次写入完整。

## 用查询替换已有表

仅 Iceberg REST 目录支持替换。继续使用上例中的独立副本，其格式版本默认为 2。下面的查询先读原来的两行，再用其中一行替换当前内容。

```sql
CREATE OR REPLACE TABLE lake.demo_shop.inventory (id, amount_text)
AS SELECT id, CAST(amount AS VARCHAR)
FROM lake.demo_shop.inventory WHERE id = 1;
```

写入计数为 1，新表只有 `(1, '100')`。已有表在一次提交中切换定义和内容，保留原 UUID、位置和未过期历史。原分区不会自动带入新定义，需要时显式指定。不能替换视图、受保护的物化视图存储表或已有 V1 表，也不能换址或降级。若原表是 V3，在 AS 前指定 `WITH (format_version = 3)`。若另一个写者先更新主快照，重新读取并确认是否仍要替换。

要仅取得结构，可另用新表名执行以下语句。

```sql
CREATE TABLE lake.demo_shop.inventory_empty (item_id, total)
AS SELECT id, amount FROM lake.demo_shop.sales WITH NO DATA;
```

新表有两个 INTEGER 列。若对已有表使用 `OR REPLACE` 和 `WITH NO DATA`，提交后当前内容为空。

## 相关操作

[普通视图和结果表](views.md) · [核查发布](../connectors/iceberg/lake-publication.md)
