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
CREATE [ OR REPLACE ] VIEW view_name AS query
```

为输出表达式给出互不冲突的名称。视图解析依赖当前目录和源对象，跨命名空间时写明限定名。普通视图目前不接受 SECURITY INVOKER、SECURITY DEFINER 和 WITH 视图属性。替换前保留原定义，核对已有查询依赖的列名和类型。

## 示例

先按 [CREATE TABLE](create-table.md) 建立本次独用的 sales 表并写入 (1,100)、(2,200)。示例在支持视图的 Iceberg REST Catalog 上运行。

```sql
CREATE VIEW lake.demo_shop.v AS
SELECT id,amount FROM lake.demo_shop.sales WHERE amount >= 200;
SHOW CREATE VIEW lake.demo_shop.v;
SELECT * FROM lake.demo_shop.v ORDER BY id;
```

返回 (2,200)。追加一笔 300 后再次查询时能看到新增订单。普通视图没有单独的 REFRESH 操作。替换与快照副本的对照见[演练](views.md)。

## 相关操作

[DROP VIEW](drop-view.md) · [CREATE MATERIALIZED VIEW](create-materialized-view.md)
