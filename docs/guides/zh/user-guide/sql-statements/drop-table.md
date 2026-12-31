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

# DROP TABLE

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

删除表。[REST 目录](../connectors/iceberg/lifecycle.md#交接-rest-基表)会收到清理文件的请求。需要保留文件并移除 REST 或原生 Glue 条目时，请使用 [unregister_table](../connectors/iceberg/procedures.md#登记与注销-iceberg-基表)。`DROP TABLE` 可能删除与另一个条目共享的文件。

若只需清空当前数据并保留定义，应先了解 TRUNCATE TABLE。

## 语法

```text
DROP TABLE [ IF EXISTS ] table_name
```

检查实际的 Catalog、Schema、表位置、快照和依赖，尤其是共享文件与已有读者。删除可能影响底层数据可用性。IF EXISTS 只针对目标不存在的情形，不能替代权限检查或消除错误目标的风险。

## 示例

仅在 [LIKE 示例](create-table.md)刚创建的独占副本上演练。

```sql
DROP TABLE lake.demo_shop.sales_copy;
SHOW TABLES FROM lake.demo_shop LIKE 'sales!_copy' ESCAPE '!';
```

列表应为空。断连后先直接查询目标，核实是否还在。不可仅凭客户端未收到确认就立即重提。

## 相关操作

[DROP VIEW](drop-view.md) · [DROP SCHEMA](drop-schema.md)
