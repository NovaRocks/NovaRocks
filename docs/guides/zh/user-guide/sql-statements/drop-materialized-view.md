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

# DROP MATERIALIZED VIEW

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

删除物化视图。保留原定义不等于保留刷新结果，恢复时可能需要重新计算。

## 语法

```text
DROP MATERIALIZED VIEW [ IF EXISTS ] view_name
```

核对公开对象名、类型、使用方及在途刷新。按公开名字操作，避免直接清理湖上的私有存储。释放公开名字和底层文件清理可能在不同时间完成。遇到不确定结果时按[运维步骤](../administration/mv-management-continuation.md)检查。

## 示例

沿用 [CREATE MATERIALIZED VIEW](create-materialized-view.md) 的独占对象和连接。

```sql
DROP MATERIALIZED VIEW lake.demo_shop.mv_sales;
SHOW TABLES FROM lake.demo_shop;
```

检查 mv_sales 消失，基表 sales 仍在。若后续还要保留基表，请勿继续执行 DROP TABLE。

## 相关操作

[CREATE MATERIALIZED VIEW](create-materialized-view.md) · [DROP VIEW](drop-view.md)
