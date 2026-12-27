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

# CREATE VIEW

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

保存可再次查询的定义。查询视图时读当前基表。需要固定某次结果时用 CTAS。

## 语法

```text
CREATE [ OR REPLACE ] VIEW [ IF NOT EXISTS ] view_name
    [ COMMENT 'text' ]
    [ SECURITY { DEFINER | INVOKER } ]
    AS query
```

为输出表达式给出互不冲突的名称。视图保存创建时的默认 Catalog 和 Schema，跨命名空间时建议写明限定名。普通视图不支持 `WITH` 视图属性。

## 选择谁的权限

读者要能读取视图中引用的输出列。检查定义里用到的表和函数时，按视图的模式选择用户。

| 模式 | 直接查询时检查谁 | 适用场景 |
|---|---|---|
| `SECURITY DEFINER`（缺省） | 视图所有者（owner）。新建时为创建者，替换时为替换者 | 让其他用户只通过视图读取数据。所有者须有相应的[受托权限](../security/access.md#普通视图的受托权限) |
| `SECURITY INVOKER` | 读者。嵌套时沿用上一层的检查身份和受托要求 | 复用查询，保留调用方对源对象的访问限制 |

普通投影和过滤中的 `CURRENT_USER`、`current_groups()` 仍返回读者及其组。**表函数参数是例外**。在分析时求值的 `sequence`、`table_changes` 参数使用该层检查的用户和组。参数中的 `CURRENT_CATALOG`、`CURRENT_SCHEMA` 使用视图保存的值，两种模式都一样。

## 同名对象已存在时

`OR REPLACE` 和 `IF NOT EXISTS` 只能选一个。

- `OR REPLACE` 同时替换定义和模式。省略 `SECURITY` 会将原来的 INVOKER 视图改成 DEFINER。替换前保存原定义，核对列名、类型和下游使用者的权限。
- `IF NOT EXISTS` 遇到已有普通视图时，检查目标的创建权限后直接成功，保留原定义和模式，跳过新查询的分析和源对象授权。同名基表或物化视图仍会报错。

文件规则要求对目标有 `OWNERSHIP`。创建和替换时按执行者的普通权限检查新查询，成功后还应以实际读者身份验证。要保留定义并转让所有者，使用 [ALTER VIEW](alter-view.md)。

## 示例

先按 [CREATE TABLE](create-table.md) 建立本次独用的 sales 表并写入 (1,100)、(2,200)。示例在支持视图的 Iceberg REST Catalog 上运行。

```sql
CREATE VIEW lake.demo_shop.v AS
SELECT id,amount FROM lake.demo_shop.sales WHERE amount >= 200;
SHOW CREATE VIEW lake.demo_shop.v;
SELECT * FROM lake.demo_shop.v ORDER BY id;
```

第二条显示 `SECURITY DEFINER`，第三条返回 (2,200)。追加一笔 300 后再次查询时能看到新增订单。普通视图没有单独的 REFRESH 操作。替换与快照副本的对照见[演练](views.md)。

## 相关操作

[DROP VIEW](drop-view.md) · [CREATE MATERIALIZED VIEW](create-materialized-view.md)
