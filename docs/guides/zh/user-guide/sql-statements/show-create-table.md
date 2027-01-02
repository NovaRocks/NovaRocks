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

# SHOW CREATE TABLE

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

取得外部表的结构和属性。

## 语法

```text
SHOW CREATE TABLE table_name
```

结果只有一行，列名为 `Create Table`，类型为 `varchar`。Hive 与 Iceberg 之间发生表转发时，按实际目标授权，输出使用目标全名。文件访问控制要求目标表的 `OWNERSHIP`，仅读取列的权限不足以查看定义。

Hive 的展示内容包括普通列、分区列和适用的格式、投影等属性，省略隐藏列。定义可能含物理位置，分享前脱敏。系统表没有对应的可修改外部表，调用返回 NOT_SUPPORTED。

## 示例

使用独占的 Iceberg REST Schema `lake.demo_shop`，将名称替换为本次专用值。先在当前连接执行 `USE lake.demo_shop`，用 `CREATE TABLE sales (id INTEGER, total DOUBLE)` 建表并执行 `INSERT INTO sales VALUES (1, 5.0), (2, NULL)`。

```sql
SHOW CREATE TABLE lake.demo_shop.sales;
```

返回的建表语句含两个字段、格式、版本和位置。复制到新表前去掉旧位置并核实属性，建表语句不包含原数据。若表只按 `void(region)` 分区，当前输出会省略该项。需要还原布局时还要核对 [Iceberg 分区定义](../connectors/iceberg/partitioning.md#核对-void-分区)。

## 相关操作

[SHOW CREATE SCHEMA](show-create-schema.md) · [CREATE TABLE](create-table.md) · [直接检查列](show-columns.md)
