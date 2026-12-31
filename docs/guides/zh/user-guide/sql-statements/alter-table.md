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
ALTER TABLE [ IF EXISTS ] table_name RENAME TO new_table_name
ALTER TABLE [ IF EXISTS ] table_name ADD COLUMN [ IF NOT EXISTS ] column_name type
ALTER TABLE [ IF EXISTS ] table_name RENAME COLUMN [ IF EXISTS ] old_name TO new_name
ALTER TABLE [ IF EXISTS ] table_name DROP COLUMN [ IF EXISTS ] column_name
ALTER TABLE [ IF EXISTS ] table_name ALTER COLUMN column_name SET DATA TYPE type
ALTER TABLE [ IF EXISTS ] table_name ALTER COLUMN column_name DROP NOT NULL
ALTER TABLE table_name SET PROPERTIES key = value [, ...]
ALTER TABLE table_name EXECUTE procedure_name [ (arguments) ]
```

## 选择动作

| 原脚本 | 当前行为和处理 |
|---|---|
| `ALTER TABLE … RENAME TO` | 同一 [REST Catalog](../connectors/iceberg/lifecycle.md#交接-rest-基表) 内调用服务端改名。原生 Glue 在同一目录内分步改名。短目标沿用原 Schema，目标必须空闲。`IF EXISTS` 只忽略源表缺失。先读[非原子改名与停写要求](../connectors/iceberg/lifecycle.md#交接-glue-基表) |
| `ALTER TABLE IF EXISTS …` 后接增列、改列名、删列、改类型或解除 NOT NULL | 表不存在时跳过。目录不可用、权限不足或对象类型不符仍报错 |
| `ADD COLUMN IF NOT EXISTS`、`RENAME COLUMN IF EXISTS`、`DROP COLUMN IF EXISTS` | 增列时同名列已存在则保留原定义。改名和删列时源列不存在则跳过。源列存在时仍检查目标重名和字段依赖 |
| `ADD COLUMN`、`RENAME COLUMN`、`DROP COLUMN` | 可用上面的无条件形式，仍受表版本、字段路径和依赖约束 |

列改名保留原字段身份和既有数据。不要先删同名列再新建来模拟改名。类型变更需要是受支持的演进，例如 INTEGER 扩为 BIGINT。设置已有列的 SET DEFAULT 和 DROP DEFAULT 均不支持。详见[演进限制](../connectors/iceberg/schema-evolution.md)。

### EXECUTE 表过程

`ALTER TABLE lake.demo_shop.sales EXECUTE optimize` 请求整理文件。参数和命名方式见[过程目录](../connectors/iceberg/README.md#表过程速查)。普通表的 optimize 可以用 WHERE 选取完整分区或文件。例如以 id 做原值分区时，可以执行 `ALTER TABLE lake.demo_shop.sales EXECUTE optimize WHERE id=1`。仍需逐行判断时会拒绝执行。去掉 WHERE 可能让其他分区也进入候选，未获准扩大范围时应停止。执行历史过期或删除孤立文件前检查其他引擎、并发写入与保留期。单独的 EXECUTE 使用预编译语句名。

## 示例

沿用 [CREATE TABLE](create-table.md) 的独占 sales 表和最初两行数据。各页独立操作，重复试验前恢复初始状态。

```sql
ALTER TABLE lake.demo_shop.sales ADD COLUMN channel VARCHAR;
ALTER TABLE lake.demo_shop.sales RENAME COLUMN channel TO source_name;
ALTER TABLE lake.demo_shop.sales ALTER COLUMN amount SET DATA TYPE BIGINT;
SELECT id, amount, source_name FROM lake.demo_shop.sales ORDER BY id;
ALTER TABLE lake.demo_shop.sales DROP COLUMN source_name;
```

查询返回 (1,100,NULL)、(2,200,NULL)，amount 的类型变为 BIGINT。删除后再查定义，确认只有 id、amount。每条变更分别提交，中间失败时先重查 SHOW CREATE、表 UUID 和字段 ID，再判断下一步。若失败发生在改名后，不要从新增 channel 重来。

## 相关操作

[表过程](../connectors/iceberg/maintenance.md) · [COMMENT ON](comment-on.md)

[逐步核对 MAP 的键和值](../connectors/iceberg/schema-evolution.md#改变映射的键和值)，包括改型失败后读取旧文件。
