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

# DROP VIEW

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

移除普通视图的名字和定义。基表是另一个对象。

## 语法

```text
DROP VIEW [ IF EXISTS ] view_name
```

确认目标是普通视图。先用 SHOW CREATE VIEW 保存定义并核对依赖，再通知使用方停止引用。普通视图改名不支持 ALTER VIEW RENAME。需切换时先用新名字创建、验证并更新引用，再删除旧名字。

## 示例

沿用 [CREATE VIEW](create-view.md) 的专用 v，在追加新订单前执行。

```sql
DROP VIEW lake.demo_shop.v;
SELECT count(*) FROM lake.demo_shop.sales;
```

初始基表仍有两行。若使用新名称创建失败，请保留原定义。物化视图应使用专用的删除命令。

## 相关操作

[CREATE VIEW](create-view.md) · [DROP MATERIALIZED VIEW](drop-materialized-view.md)
