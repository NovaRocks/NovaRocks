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

# UPDATE

[带 NULL 的更新预览与零行对照](mutation-checks.md#先识别不会被条件选中的行)

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

在 V2 表的主分支或 V3 表中修改匹配行的指定列。未列出的列保留原值。

目标表有行过滤或列掩码时返回 `NOT_SUPPORTED`，即使不更新受限列也一样。 参见[行过滤与列掩码](../security/access.md#行过滤与列掩码)。

## 语法

```text
UPDATE table_name [ @branch ] SET column = expression [, ...] [ WHERE condition ]
```

WHERE 只选择判断为 TRUE 的行，省略时会修改整个目标。先用 SELECT 预览相同条件下的原值和新值，再确认目标列类型与约束。关联另一张表更新用 MERGE，当前不接受 UPDATE 后直接接 FROM。行级改变涉及读取、写入与发布，对其他并发修改的处理见[提交条件](../connectors/iceberg/dml.md#并发提交政策)。

## 示例

本组示例按 [INSERT](insert-into.md) → [UPDATE](update.md) → [MERGE](merge-into.md) → [DELETE](delete.md) → [TRUNCATE](truncate-table.md) 串行执行。使用独占 REST Schema，将 demo_shop 换成你的名称。 此时有 3 行，id=1 的金额为 100。

```sql
UPDATE lake.demo_shop.sales SET amount=amount+50 WHERE id=1;
SELECT id,amount FROM lake.demo_shop.sales ORDER BY id;
```

更新 1 行，得到 (1,150)、(2,200)、(3,300)。再次执行会再加 50。状态不明时先查 id=1 对应行和快照记录。相同操作对 V2 表会在版本检查时失败，本例测试得到 GENERIC_USER_ERROR，原数据保持不变。

## 相关操作

[MERGE INTO](merge-into.md) · [删除向量](../connectors/iceberg/deletion-vectors.md)
