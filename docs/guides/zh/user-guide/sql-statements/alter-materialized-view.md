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

调整物化视图的名称、所有者或支持的属性。修改分区方式可能涉及结果存储的重组。改分区需要目标的 `OWNERSHIP`，并从执行者开始检查定义中引用的对象，无需另授目标的 `UPDATE`。

## 语法

```text
ALTER MATERIALIZED VIEW [ IF EXISTS ] name RENAME TO new_name
ALTER MATERIALIZED VIEW [ IF EXISTS ] name SET PROPERTIES property = value [, ...]
ALTER MATERIALIZED VIEW name SET AUTHORIZATION [ USER ] user_name
```

先保存完整定义与当前可读状态。分区列须来自视图输出，允许的转换受视图形态约束。当前没有通用的 ALTER MATERIALIZED VIEW EXECUTE。表过程不能直接用在物化视图或其私有存储上。

## 示例

在同一连接中使用 `USE lake.demo_shop` 选定独占 Schema，沿用[刷新示例](refresh-materialized-view.md)。

```sql
ALTER MATERIALIZED VIEW mv_sales SET PROPERTIES partitioning = ARRAY['id'];
SHOW CREATE MATERIALIZED VIEW lake.demo_shop.mv_sales;
```

检查新定义有 `partitioning = ARRAY['id']`。本版本这条 SET PROPERTIES 使用三段目标名时可能返回 `GENERIC_INTERNAL_ERROR` 并提示默认 Catalog 名称不符。先指定默认上下文，再使用不带前缀的准确名字。变更后检查刷新和查询结果，再调整依赖方。

## 转让所有者

```sql
ALTER MATERIALIZED VIEW lake.demo_shop.mv_sales SET AUTHORIZATION USER NewOwner;
EXPLAIN REFRESH MATERIALIZED VIEW lake.demo_shop.mv_sales;
```

转让保留已有结果，不触发重算。读者需要展开定义时，系统检查 `NewOwner` 的权限。转让不会给新所有者授权，应先核对其[读取和受托权限](../security/access.md#物化视图的所有者和刷新权限)。

转让不改变刷新身份。在途刷新和后续刷新都从各自的执行用户开始检查。上例第二条语句还要求执行者有目标的 `UPDATE` 并通过定义的读取检查。输入没有变化时，计划显示 `MV refresh: NoChange`。

文件规则要求执行者对物化视图有 `OWNERSHIP`，且 `authorization` 允许转给目标用户。用户名保留大小写，系统不查验它是否存在。缺少所有者属性的物化视图也可以这样补上。其他引擎创建的物化视图同样可以转让。

| 错误码 | 检查项 |
|---|---|
| `TABLE_NOT_FOUND` | 名称不存在，或指向基表、普通视图等其他对象。普通视图用 [ALTER VIEW](alter-view.md) |
| `NOT_SUPPORTED` | 目标是 `ROLE` |
| `INVALID_ARGUMENTS` | 目标用户名全为空白 |
| `PERMISSION_DENIED` | 核对执行者的 `OWNERSHIP`。转让时还要检查转让规则，改变分区时还要检查源对象权限 |

同一物化视图的替换和转让以最后提交的为准。需要确定的顺序时串行执行。

## 相关操作

[创建条件](create-materialized-view.md) · [重新刷新](refresh-materialized-view.md)
