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

一次建表并写入查询结果，通常简称 CTAS。要求目标 REST Catalog 具备暂存建表与发布能力。

[对照 CTAS 和普通表](../connectors/iceberg/table-properties.md#新表与版本)，核对目标的格式和分区。

## 语法

```text
CREATE TABLE [ IF NOT EXISTS ] target
    [ COMMENT 'text' ] [ WITH (property = value [, ...]) ] AS query [ WITH DATA ]
```

列名来自查询输出，在 SELECT 中给表达式加别名。当前不接受目标表名后的列别名列表。数据类型必须有目标表映射，计算前按需显式转换。目标格式版本由目标设置决定。WITH NO DATA 和 OR REPLACE 当前均不支持。只要空表时选择显式列或符合限制的 LIKE。

## 示例

沿用 [CREATE TABLE](create-table.md) 的独占 sales 表和最初两行数据。各页独立操作，重复试验前恢复初始状态。

```sql
CREATE TABLE lake.demo_shop.inventory AS SELECT id,amount FROM lake.demo_shop.sales;
INSERT INTO lake.demo_shop.sales VALUES (3,300);
SELECT count(*),sum(amount) FROM lake.demo_shop.inventory;
SELECT count(*),sum(amount) FROM lake.demo_shop.sales;
```

CTAS 写入 2 行。两次查询分别得到 (2,300)、(3,600)。副本不会跟随源表变化。发布结果未知时，暂停重提，按[提交核对](../connectors/iceberg/lake-publication.md#其他操作要看什么)检查原表身份、操作标记与发布快照。用 IF NOT EXISTS 重提无法证明上次写入完整。

## 相关操作

[普通视图和结果表](views.md) · [核查发布](../connectors/iceberg/lake-publication.md)
