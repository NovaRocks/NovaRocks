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

# SHOW CREATE VIEW

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

检查保存的视图查询。

## 语法

```text
SHOW CREATE VIEW view_name
```

返回 `View` 和 `Create View` 两列。前者是视图名，后者包含限定名、已有注释、`SECURITY DEFINER` 或 `SECURITY INVOKER` 以及保存的查询。Iceberg 和本地普通视图都支持。查看定义不会执行查询，文件规则要求对目标有 `OWNERSHIP`。

**输出不显示所有者的用户名。** 按输出重建 DEFINER 视图时，执行重建的用户成为所有者。迁移前请单独记录原所有者，重建后按需用 [ALTER VIEW](alter-view.md) 转回，再用读者身份验证。

## 示例

在可写 Iceberg REST Catalog 的独占 Schema 中运行，将 `lake.demo_shop` 替换成本次专用名称。确认视图名 `security_contract` 和表名 `missing_source` 未使用。

```sql
USE lake.demo_shop;
CREATE VIEW lake.demo_shop.security_contract COMMENT 'saved' AS SELECT 1 AS marker;
SHOW CREATE VIEW security_contract;
CREATE VIEW IF NOT EXISTS lake.demo_shop.security_contract SECURITY INVOKER AS
SELECT * FROM lake.demo_shop.missing_source;
SHOW CREATE VIEW security_contract;
```

两次结果都包含 `COMMENT 'saved' SECURITY DEFINER AS` 和 `SELECT 1 AS marker`。视图已存在，第二次创建跳过了新查询的分析。要切换模式，请显式替换。

```sql
CREATE OR REPLACE VIEW lake.demo_shop.security_contract COMMENT 'saved'
SECURITY INVOKER AS SELECT 2 AS marker;
SHOW CREATE VIEW security_contract;
DROP VIEW IF EXISTS lake.demo_shop.security_contract;
```

这次显示 `SECURITY INVOKER` 和 `SELECT 2 AS marker`。最后一条只清理本例视图。

## 相关操作

[CREATE VIEW](create-view.md) · [SHOW CREATE MATERIALIZED VIEW](show-create-materialized-view.md)
