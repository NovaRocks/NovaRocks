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

# DROP BRANCH

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

移除指定表的分支引用。这个操作不会把分支内容合并到主分支。

使用系统级文件授权时不支持此操作，先查[分支管理和写入条件](../connectors/iceberg/branches-and-tags.md)。

## 语法

```text
DROP BRANCH [ IF EXISTS ] name IN TABLE table_name
```

先查 `"sales$refs"` 确认引用属于目标表且类型是 BRANCH。若仍要保留某段历史，先确认另有引用或保留条件覆盖相应快照。标签使用不同的 drop_tag 过程。

## 示例

沿用 [CREATE BRANCH](create-branch.md) 的独占表与演示分支。

```sql
DROP BRANCH dev IN TABLE lake.demo_shop.sales;
SELECT name FROM lake.demo_shop."sales$refs" ORDER BY name;
```

原示例现在只剩 main。撤掉保护引用后，后续清理可能使历史不可读。误删后先检查原快照是否仍被保留，再判断能否重建。

## 相关操作

[CREATE BRANCH](create-branch.md) · [维护](../connectors/iceberg/maintenance.md)
