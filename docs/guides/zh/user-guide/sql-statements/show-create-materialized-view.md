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

# SHOW CREATE MATERIALIZED VIEW

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

核实物化视图的存储和过期策略。

## 语法

```text
SHOW CREATE MATERIALIZED VIEW view_name
```

返回单列 `Create Materialized View`。核对 GRACE PERIOD、WHEN STALE、存储属性及源查询。查看定义不会触发刷新。输出不显示所有者，照它重新创建时，执行者成为新的所有者。需要核对所有者时，查看 Catalog 视图元数据中的 `trino.run-as-owner`。

## 示例

先按 [创建物化视图](create-materialized-view.md)配置默认目录，创建示例对象。

```sql
SHOW CREATE MATERIALIZED VIEW lake.demo_shop.mv_sales;
```

省略宽限的定义不显示 `GRACE PERIOD`，显式零宽限会保留。默认过时行为为 `WHEN STALE INLINE`。刷新状态另查系统表。

## 相关操作

[查看刷新状态](system-tables.md) · [手工刷新](refresh-materialized-view.md)
