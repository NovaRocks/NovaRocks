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

把一批源记录与 V2 主分支或 V3 目标表按条件匹配，更新、删除或插入。

来源应用读取策略。目标有行过滤或列掩码时返回 `NOT_SUPPORTED`。 参见[行过滤与列掩码](../security/access.md#行过滤与列掩码)。

## 语法

```text
MERGE INTO target [ @branch ] [ AS t ]
USING source [ AS s [(column [, ...])] ] ON condition
when_clause [ when_clause ... ]

when_clause:
    WHEN MATCHED [ AND condition ] THEN { UPDATE SET column = expression [, ...] | DELETE }
  | WHEN NOT MATCHED [ AND condition ] THEN INSERT [ (column [, ...]) ] VALUES (expression [, ...])
```

至少写一条 WHEN。同一类可以重复。ON 为 TRUE 时，对这对来源行与目标行按书写顺序选择第一条条件为 TRUE 的 MATCHED。FALSE 和 NULL 都继续向下找。没有选中动作时，目标行保持原样。只有找不到任何匹配目标的来源行才尝试 NOT MATCHED。用等号比较两个 NULL 不会得到 TRUE。

来源可以是表、查询或带列别名的 `(VALUES …) AS s(id, amount)`。未限定的表名在会话当前目录和 Schema 中解析。目标写全名不会改变来源的解析位置。两侧有同名列时用表别名限定。所有动作均需通过权限和类型检查，只有选中的动作才求赋值表达式的值。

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

若再向来源表加入 (2,10)，用相同 ON 和 UPDATE 分支会让同一目标行匹配两条源记录。本例返回 `MERGE_TARGET_ROW_MULTIPLE_MATCHES`，目标仍为上述四行。命中同一分支、未选动作以及同键新行的行为分别见[重复来源示例](../connectors/iceberg/order-updates.md#哪些重复会触发错误)。不要用任意顺序挑一条记录重试。先排查键、版本和发生时间。做这个失败对照时另查 [FE 的最终退出记录](../administration/lifecycle.md#退出码是-0还需要看什么)。

## 相关操作

[DELETE](delete.md) · [分支上的 MERGE](../connectors/iceberg/branches-and-tags.md#用-merge-写入指定-branch)

## 只删除命中的行

同一批数据可以用 SELECT 子查询生成来源。可以在查询内给列命名，也可以在关系别名后指定列名。

在[分支演练](delete.md#清空一个分支并核对主分支)最后一步之后、删除实验表之前，主分支上有订单 1 和 2。以下操作只删除订单 2。

```sql
MERGE INTO lake.demo_shop.sales t
USING (SELECT 2 AS id) s ON t.id=s.id
WHEN MATCHED THEN DELETE;
SELECT * FROM lake.demo_shop.sales ORDER BY id;
```

MERGE 的计数为 1，保留 (1,9)。若来源只用于判断记录是否存在，可以改用 [DELETE 与 EXISTS](delete.md#用子查询筛选)。EXISTS 中重复的来源行不会造成 MERGE 的重复匹配错误。

参见[文本金额写入实测](../connectors/iceberg/dml.md#文本金额会写成什么)，对照 NaN、无穷值、无法解析的文本与必填列拒绝时的快照。
