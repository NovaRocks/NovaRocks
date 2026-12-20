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

# 用一张 V3 表对照分支写入、更新和删除

[读写语句](dml.md) · [分支和标签](branches-and-tags.md) · [快照读取](time-travel.md) · [行血缘](row-lineage.md)

以下练习在[可写 REST Catalog](catalog.md) 上执行。使用新建的独占 Schema 替换所有 `demo_shop`。需要两个新表名 sales 和 updates。每条写语句单独提交，遇到失败先核实所在步骤和当前表状态，重复追加会改变后续答案。

## 固定原始版本

```sql
CREATE TABLE lake.demo_shop.sales (id INTEGER, amount INTEGER)
WITH (format_version = 3);
INSERT INTO lake.demo_shop.sales VALUES (1,100),(2,200),(3,300);
CREATE TABLE lake.demo_shop.updates (id INTEGER, amount INTEGER)
WITH (format_version = 3);
INSERT INTO lake.demo_shop.updates VALUES (2,250),(4,400);
ALTER TABLE lake.demo_shop.sales EXECUTE create_tag(name => 'original');
CREATE BRANCH dev IN TABLE lake.demo_shop.sales;
```

此时 main、dev、original 都指向包含三笔交易的快照。变更表里 2 是已有订单，4 是新订单。先核对来源键是否唯一，避免同一个目标被多行命中。

## 在 dev 试合并

```sql
MERGE INTO lake.demo_shop.sales @dev AS t
USING lake.demo_shop.updates AS s ON t.id = s.id
WHEN MATCHED THEN UPDATE SET amount = s.amount
WHEN NOT MATCHED THEN INSERT (id,amount) VALUES (s.id,s.amount);
SELECT count(*), sum(amount)
FROM lake.demo_shop.sales FOR VERSION AS OF 'dev';
SELECT count(*), sum(amount) FROM lake.demo_shop.sales;
```

dev 更新一行、增加一行，合计 4 行 1050。普通表名仍读 main，结果是 3 行 600。指定写入分支用 `@dev`，指定读取引用用 `FOR VERSION AS OF 'dev'`。不要向标签写入。

## 在 main 执行变更

```sql
UPDATE lake.demo_shop.sales SET amount = amount + 20 WHERE id = 1;
MERGE INTO lake.demo_shop.sales t
USING lake.demo_shop.updates s ON t.id = s.id
WHEN MATCHED THEN UPDATE SET amount = s.amount
WHEN NOT MATCHED THEN INSERT (id,amount) VALUES (s.id,s.amount);
DELETE FROM lake.demo_shop.sales WHERE id = 3;
SELECT m.id, m.amount, b.amount AS original_amount
FROM lake.demo_shop.sales m
LEFT JOIN lake.demo_shop.sales FOR VERSION AS OF 'original' b ON m.id = b.id
ORDER BY m.id;
```

| id | amount | original_amount |
|---:|---:|---:|
| 1 | 120 | 100 |
| 2 | 250 | 200 |
| 4 | 400 | NULL |

main 合计 770。左侧是当前数据，已删除的 3 不会出现在结果中。调换连接顺序可找出原先存在、现已消失的交易。

```sql
SELECT id, amount, _row_id, _last_updated_sequence_number
FROM lake.demo_shop.sales ORDER BY id;
SELECT name, type FROM lake.demo_shop."sales$refs" ORDER BY name;
SELECT count(*), sum(amount)
FROM lake.demo_shop.sales FOR VERSION AS OF 'original';
```

观察更新后的行标识和版本，不要按提交次数猜测具体编号。引用清单应有两个 BRANCH 和一个 TAG。原版本仍为 3 行 600。`SHOW STATS` 中的估算行数和文件记录数都不能代替实际查询校验。

## 清理

确认以下引用和表都由本例创建后执行。删除分支不会将该分支的修改合并回 main。

```sql
DROP BRANCH dev IN TABLE lake.demo_shop.sales;
ALTER TABLE lake.demo_shop.sales EXECUTE drop_tag(name => 'original');
DROP TABLE lake.demo_shop.updates;
DROP TABLE lake.demo_shop.sales;
```
