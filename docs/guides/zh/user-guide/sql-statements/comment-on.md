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
COMMENT ON TABLE table_name IS 'text'
COMMENT ON COLUMN table_name.column_name IS 'text'
COMMENT ON COLUMN materialized_view_name.column_name IS { 'text' | NULL }
COMMENT ON MATERIALIZED VIEW view_name IS { 'text' | NULL }
```

字符串内的单引号写两次。普通表和普通表列支持写入或替换文本，`IS NULL` 会被拒绝。空字符串仍是文本。物化视图及其输出列支持 `IS NULL` 清除。要修改普通视图的说明，先核对对象类型，当前不接受 COMMENT ON VIEW。说明文字可能被元数据查询读取，勿放访问凭据。

## 示例

沿用 [CREATE TABLE](create-table.md) 的独占 sales 表和最初两行数据。各页独立操作，重复试验前恢复初始状态。

```sql
COMMENT ON TABLE lake.demo_shop.sales IS 'orders';
COMMENT ON COLUMN lake.demo_shop.sales.amount IS 'gross';
SHOW CREATE TABLE lake.demo_shop.sales;
```

建表定义含表级 orders 和 amount 列上的 gross。分别试验 `COMMENT ON TABLE lake.demo_shop.sales IS NULL` 和 `COMMENT ON COLUMN lake.demo_shop.sales.amount IS NULL`，每次拒绝后重查定义，两条注释和列类型应不变。

### 物化视图的注释

在启用物化视图的 REST 环境中，使用[新建的演练视图](create-materialized-view.md#示例)。仅对公开视图操作。先保存原始定义，按顺序写入并检查。

```sql
COMMENT ON MATERIALIZED VIEW lake.demo_shop.mv_sales IS 'report';
COMMENT ON COLUMN lake.demo_shop.mv_sales.amount IS 'gross';
SELECT comment FROM system.metadata.materialized_views
WHERE catalog_name='lake' AND schema_name='demo_shop' AND name='mv_sales';
```

查询应返回 report。由有权限的管理员核对当前视图版本对应的 Schema，amount 字段的 `doc` 应为 gross。然后清除这两项。

```sql
COMMENT ON COLUMN lake.demo_shop.mv_sales.amount IS NULL;
COMMENT ON MATERIALIZED VIEW lake.demo_shop.mv_sales IS NULL;
```

重查上面的系统表，注释应为 NULL，当前视图 Schema 中的 amount 不再附有 gross。不要读私有存储表来判断公开列的注释。检查完成后先[删除演练视图](drop-materialized-view.md)，再清理独占基表。

## 相关操作

[ALTER TABLE](alter-table.md) · [物化视图](create-materialized-view.md)
