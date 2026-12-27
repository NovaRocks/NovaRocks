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

# COMMENT ON

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

更新表、列或物化视图的说明文字，不改写列中的数据。

## 语法

```text
COMMENT ON TABLE table_name IS { 'text' | NULL }
COMMENT ON COLUMN table_name.column_name IS { 'text' | NULL }
COMMENT ON MATERIALIZED VIEW view_name IS { 'text' | NULL }
```

字符串内的单引号写两次。用 NULL 清除注释。要修改普通视图的说明，先核对对象类型，当前不接受 COMMENT ON VIEW。说明文字可能被元数据查询读取，勿放访问凭据。

## 示例

沿用 [CREATE TABLE](create-table.md) 的独占 sales 表和最初两行数据。各页独立操作，重复试验前恢复初始状态。

```sql
COMMENT ON TABLE lake.demo_shop.sales IS 'orders';
COMMENT ON COLUMN lake.demo_shop.sales.amount IS 'gross';
SHOW CREATE TABLE lake.demo_shop.sales;
```

建表定义含表级 orders 和 amount 列上的 gross。清除其中一项时，分别确认另一项和列类型没有变化。

## 相关操作

[ALTER TABLE](alter-table.md) · [物化视图](create-materialized-view.md)
