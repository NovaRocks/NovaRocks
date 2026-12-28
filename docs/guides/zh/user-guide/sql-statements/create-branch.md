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

# CREATE BRANCH

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

为已存在的表建立一个有独立名字的快照引用。可以让试验写入和主分支分开。

使用系统级文件授权时不支持此操作，先查[分支管理和写入条件](../connectors/iceberg/branches-and-tags.md)。

## 语法

```text
CREATE [ OR REPLACE ] BRANCH [ IF NOT EXISTS ] name
    [ WITH (snapshot_id = snapshot_id) ] IN TABLE table_name
```

使用有快照的 V3 表。省略 snapshot_id 时先查当前快照。需要重现历史时填入该表真实存在的 ID。IF NOT EXISTS 和 OR REPLACE 互斥。替换已有分支会移动引用，先记录原指向和依赖方。main 为保留名，不能用同名标签代替分支。

## 示例

先按 [CREATE TABLE](create-table.md) 建立本次独用的 sales 表并写入 (1,100)、(2,200)。示例在支持视图的 Iceberg REST Catalog 上运行。

```sql
CREATE BRANCH dev IN TABLE lake.demo_shop.sales;
SELECT name,type FROM lake.demo_shop."sales$refs" ORDER BY name;
```

若原来只有 main，应看到 dev 和 main，类型均为 BRANCH。要写入 dev，先核对[目标引用写法](../connectors/iceberg/branches-and-tags.md#写入指定-branch)。SHOW BRANCHES 和 FAST FORWARD 目前不可用。

## 相关操作

[DROP BRANCH](drop-branch.md) · [时间旅行](../connectors/iceberg/time-travel.md)
