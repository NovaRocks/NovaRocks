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

# ALTER MATERIALIZED VIEW

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

调整物化视图名称或支持的属性。修改分区方式可能涉及结果存储的重组。

## 语法

```text
ALTER MATERIALIZED VIEW [ IF EXISTS ] name RENAME TO new_name
ALTER MATERIALIZED VIEW [ IF EXISTS ] name SET PROPERTIES property = value [, ...]
```

先保存完整定义与当前可读状态。分区列须来自视图输出，允许的转换受视图形态约束。当前没有通用的 ALTER MATERIALIZED VIEW EXECUTE。表过程不能直接用在物化视图或其私有存储上。

## 示例

在同一连接中使用 `USE lake.demo_shop` 选定独占 Schema，沿用[刷新示例](refresh-materialized-view.md)。

```sql
ALTER MATERIALIZED VIEW mv_sales SET PROPERTIES partitioning = ARRAY['id'];
SHOW CREATE MATERIALIZED VIEW lake.demo_shop.mv_sales;
```

检查新定义有 `partitioning = ARRAY['id']`。本版本这条 SET PROPERTIES 使用三段目标名时可能返回 `GENERIC_INTERNAL_ERROR` 并提示默认 Catalog 名称不符。先指定默认上下文，再使用不带前缀的准确名字。变更后检查刷新和查询结果，再调整依赖方。

## 相关操作

[创建条件](create-materialized-view.md) · [重新刷新](refresh-materialized-view.md)
