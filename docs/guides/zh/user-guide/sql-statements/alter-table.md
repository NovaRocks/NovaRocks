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

# ALTER TABLE

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

对已存在的表演进结构、调整属性或发起表过程。先保存 SHOW CREATE 结果，再检查所依赖的视图、写入方和分区字段。

用[普通表属性](../connectors/iceberg/table-properties.md#从声明到结果)区分省略、DEFAULT 与显式 NULL。

## 语法

```text
ALTER TABLE table_name RENAME TO new_name
ALTER TABLE table_name ADD COLUMN [ IF NOT EXISTS ] column_name type
ALTER TABLE table_name RENAME COLUMN [ IF EXISTS ] old_name TO new_name
ALTER TABLE table_name DROP COLUMN [ IF EXISTS ] column_name
ALTER TABLE table_name ALTER COLUMN column_name SET DATA TYPE type
ALTER TABLE table_name ALTER COLUMN column_name DROP NOT NULL
ALTER TABLE table_name SET PROPERTIES key = value [, ...]
ALTER TABLE table_name EXECUTE procedure_name [ (arguments) ] [ WHERE condition ]
```

## 选择动作

改名保留同一对象的既有数据，字段演进按 Iceberg 字段身份解释。不要先删同名列再新建来模拟改名。类型变更需要是受支持的演进，例如 INTEGER 扩为 BIGINT。设置已有列的 SET DEFAULT 和 DROP DEFAULT 均不支持。详见[演进限制](../connectors/iceberg/schema-evolution.md)。

### EXECUTE 表过程

`ALTER TABLE lake.demo_shop.sales EXECUTE optimize` 请求整理文件。哪些过程允许参数、命名参数和 WHERE 由[过程目录](../connectors/iceberg/README.md#表过程速查)决定。执行历史过期或删除孤立文件前检查其他引擎、并发写入与保留期。单独的 EXECUTE 使用预编译语句名。

## 示例

沿用 [CREATE TABLE](create-table.md) 的独占 sales 表和最初两行数据。各页独立操作，重复试验前恢复初始状态。

```sql
ALTER TABLE lake.demo_shop.sales ADD COLUMN channel VARCHAR;
ALTER TABLE lake.demo_shop.sales RENAME COLUMN channel TO source_name;
ALTER TABLE lake.demo_shop.sales ALTER COLUMN amount SET DATA TYPE BIGINT;
SELECT id, amount, source_name FROM lake.demo_shop.sales ORDER BY id;
ALTER TABLE lake.demo_shop.sales DROP COLUMN source_name;
```

查询返回 (1,100,NULL)、(2,200,NULL)，amount 的类型变为 BIGINT。删除后再查定义，确认只有 id、amount。每条变更分别提交，中间失败时按当前实际结构继续。

## 相关操作

[表过程](../connectors/iceberg/maintenance.md) · [COMMENT ON](comment-on.md)

[逐步核对 MAP 的键和值](../connectors/iceberg/schema-evolution.md#改变映射的键和值)，包括改型失败后读取旧文件。
