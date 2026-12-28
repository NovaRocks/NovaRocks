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

# MERGE INTO

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

把一批源记录与 V3 目标表按条件匹配，更新、删除或插入。

来源应用读取策略。目标有行过滤或列掩码时返回 `NOT_SUPPORTED`。 参见[行过滤与列掩码](../security/access.md#行过滤与列掩码)。

## 语法

```text
MERGE INTO target [ @branch ] [ AS t ]
USING source AS s ON condition
[ WHEN MATCHED [ AND condition ] THEN { UPDATE SET column = expression [, ...] | DELETE } ]
[ WHEN NOT MATCHED [ AND condition ] THEN INSERT [ (column [, ...]) ] VALUES (expression [, ...]) ]
```

至少给一个动作。每类 WHEN 当前最多一条。选择 MATCHED 后即使附加条件为假，也不会改走 NOT MATCHED。ON 用于判断是否匹配，分支条件负责决定是否实施该动作。相等比较对 NULL 键的结果是未知，迁移前必须明确空键应否匹配。

使用表或受支持的带别名 SELECT 子查询作来源。直接把 `(VALUES …) AS s(id,amount)` 用作这里的来源会被拒绝。先按匹配键检查源记录是否重复，明确冲突时保留哪条记录，再写入。

## 示例

本组示例按 [INSERT](insert-into.md) → [UPDATE](update.md) → [MERGE](merge-into.md) → [DELETE](delete.md) → [TRUNCATE](truncate-table.md) 串行执行。使用独占 REST Schema，将 demo_shop 换成你的名称。 请先完成 UPDATE。

```sql
CREATE TABLE lake.demo_shop.updates (id INTEGER, amount INTEGER) WITH (format_version=3);
INSERT INTO lake.demo_shop.updates VALUES (2,250),(4,400);
MERGE INTO lake.demo_shop.sales AS t
USING lake.demo_shop.updates AS s ON t.id=s.id
WHEN MATCHED THEN UPDATE SET amount=s.amount
WHEN NOT MATCHED THEN INSERT (id,amount) VALUES (s.id,s.amount);
SELECT id,amount FROM lake.demo_shop.sales ORDER BY id;
```

MERGE 返回 2。订单 2 从 200 改为 250，新增订单 4。1 和 3 没有源记录，最终为 (1,150)、(2,250)、(3,300)、(4,400)。

若再向来源表加入 (2,10)，用相同 ON 和 UPDATE 分支会让同一目标行匹配两条源记录。本例返回 `MERGE_TARGET_ROW_MULTIPLE_MATCHES`，目标仍为上述四行。命中同一分支、未选动作以及同键新行的行为分别见[四组重复来源](../connectors/iceberg/order-updates.md#哪些重复会触发错误)。不要用任意顺序挑一条记录重试。先排查键、版本和发生时间。做这个失败对照时另查 [FE 的最终退出记录](../administration/lifecycle.md#退出码是-0还需要看什么)。

## 相关操作

[DELETE](delete.md) · [分支上的 MERGE](../connectors/iceberg/branches-and-tags.md#用-merge-写入指定-branch)

## 只删除命中的行

同一批数据可以用 SELECT 子查询生成来源。为子查询起关系别名，在查询内部给每列命名。关系别名后再带一组列名会被拒绝。用实际表作来源时直接写表名，不能在这个位置携带历史版本或分支限定。

在[分支演练](delete.md#清空一个分支并核对主分支)最后一步之后、删除实验表之前，主分支上有订单 1 和 2。以下操作只删除订单 2。

```sql
MERGE INTO lake.demo_shop.sales t
USING (SELECT 2 AS id) s ON t.id=s.id
WHEN MATCHED THEN DELETE;
SELECT * FROM lake.demo_shop.sales ORDER BY id;
```

MERGE 的计数为 1，保留 (1,9)。如果来源只用于筛选，这种形式可以避免在 DELETE 谓词中直接放入当前不支持的子查询。仍需满足 V3 要求并先排除重复匹配。

参见[文本金额写入实测](../connectors/iceberg/dml.md#文本金额会写成什么)，对照 NaN、无穷值、无法解析的文本与必填列拒绝时的快照。
