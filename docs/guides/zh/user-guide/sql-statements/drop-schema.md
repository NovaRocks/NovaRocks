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

# DROP SCHEMA

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

移除不再需要的 Schema。先核对依赖、所有者和完整名称。

## 语法

```text
DROP SCHEMA [ IF EXISTS ] [catalog.]schema [ RESTRICT | CASCADE ]
```

普通删除要求命名空间已空。先处理物化视图和普通视图，再处理基表。CASCADE 请求连同依赖内容一起处理，支持范围由实现决定，存在数据丢失风险。不要把它作为非空错误的自动重试。

## 示例

只在本次独占且已清空的 Schema 上逐条执行。

```sql
SHOW TABLES FROM lake.demo_shop;
DROP SCHEMA lake.demo_shop;
SHOW SCHEMAS FROM lake LIKE 'demo!_shop' ESCAPE '!';
```

第一条应为空才继续。最后一条也应为空。若仍有名称，先检查连接指向的 Catalog 和前一条语句的最终结果。不能从名称被移除推断每个外部文件都已删除。

## 相关操作

[DROP TABLE](drop-table.md) · [CREATE SCHEMA](create-schema.md)
