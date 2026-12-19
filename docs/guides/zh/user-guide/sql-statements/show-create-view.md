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

返回 `View` 和 `Create View`。先确认名字对应普通视图。查看定义不会执行其中的查询。

## 示例

使用独占的 Iceberg REST Schema `lake.demo_shop`，将名称替换为本次专用值。先在当前连接执行 `USE lake.demo_shop`，用 `CREATE TABLE sales (id INTEGER, total DOUBLE)` 建表并执行 `INSERT INTO sales VALUES (1, 5.0), (2, NULL)`。另需可用的新名字 `v`。

```sql
CREATE VIEW lake.demo_shop.v AS SELECT id FROM lake.demo_shop.sales;
SHOW CREATE VIEW lake.demo_shop.v;
DROP VIEW lake.demo_shop.v;
```

第二条应含 `SELECT id`。最后一条只移除本次的视图，源表保留。

## 相关操作

[CREATE VIEW](create-view.md) · [SHOW CREATE MATERIALIZED VIEW](show-create-materialized-view.md)
