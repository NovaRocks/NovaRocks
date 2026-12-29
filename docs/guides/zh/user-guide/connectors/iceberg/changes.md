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

## 同一笔删除在三个版本上有什么不同

用新建的独占 REST Schema，先选中它，确认 s、t、sales 均不存在。准备建表、读写、修改分区与引用、清理权限。沿用[字段演进](schema-evolution.md#新旧文件同读)的四个订单号和金额，增加地区列，按地区拆文件。每张表独立建四行，合计 20.00。V1 的第一次删除预期失败，分开执行。

```sql
CREATE TABLE s (id INTEGER, amount DECIMAL(9,2), region VARCHAR)
WITH (format_version=1, partitioning=ARRAY['region']);
INSERT INTO s VALUES (1,12.30,'A'),(2,6.60,'A'),(3,0.01,'B'),(4,1.09,'B');
SELECT snapshot_id FROM "s$refs";
DELETE FROM s WHERE id=1;
SELECT id,amount FROM s ORDER BY id;
SELECT content,record_count FROM "s$files" ORDER BY 1,2;
SELECT snapshot_id FROM "s$refs";
DELETE FROM s WHERE region='B';
SELECT id,amount FROM s ORDER BY id;

CREATE TABLE t (id INTEGER, amount DECIMAL(9,2), region VARCHAR)
WITH (format_version=2, partitioning=ARRAY['region']);
INSERT INTO t VALUES (1,12.30,'A'),(2,6.60,'A'),(3,0.01,'B'),(4,1.09,'B');
SELECT snapshot_id FROM "t$refs";
DELETE FROM t WHERE id=1;
SELECT id,amount FROM t ORDER BY id;
SELECT content,record_count FROM "t$files" ORDER BY 1,2;
SELECT snapshot_id FROM "t$refs";
DELETE FROM t WHERE region='B';
SELECT id,amount FROM t ORDER BY id;
```

| 表 | 只删订单 1 后 | 文件证据 | 再删 B 区后 |
|---|---|---|---|
| s，V1 | 本版此例返回 `COLUMN_NOT_FOUND`，消息提到内部列 `_spec_id`，四行仍在 | 头不变，两份 content=0 数据各两行 | 删除 2 行，剩下 1、2 |
| t，V2 | 返回 1，剩下 2、3、4 | 头改变，原数据文件仍在，另有 content=1 的一条位置删除记录 | 删除 2 行，剩下 2 |

条件 id=1 只覆盖 A 的一部分，V1 不能靠移除整份文件完成。不要给业务表补一个同名内部列。地区等值可以由当前分区证明整文件命中。文件记录数之和可能包含已经由删除文件排除的行。V3 的部分删除另看[删除向量](deletion-vectors.md)。

## 分开核对三个引用

独立执行本节即可创建 V3 练习表。保存第一组查询返回的真实快照号，记作 S。保持其它写入方停用。

```sql
CREATE TABLE sales (id INTEGER, amount DECIMAL(9,2), region VARCHAR)
WITH (format_version=3, partitioning=ARRAY['region']);
INSERT INTO sales VALUES (1,12.30,'A'),(2,6.60,'A'),(3,0.01,'B'),(4,1.09,'B');
ALTER TABLE sales EXECUTE create_tag(name => 'before_change');
CREATE BRANCH dev IN TABLE sales;
SELECT name,type,snapshot_id FROM "sales$refs" ORDER BY name;
```

```sql
UPDATE sales @dev SET amount=7.60 WHERE id=2;
SELECT id,amount FROM sales FOR VERSION AS OF 'dev' ORDER BY id;
SELECT id,amount FROM sales ORDER BY id;
SELECT name,type,snapshot_id FROM "sales$refs" ORDER BY name;
DELETE FROM sales WHERE region='B';
ALTER TABLE sales SET PROPERTIES partitioning=ARRAY['region','id'];
INSERT INTO sales VALUES (5,2.00,'C');
SELECT spec_id,content,record_count FROM "sales$files" ORDER BY 1,2,3;
SELECT id,amount FROM sales ORDER BY id;
SELECT id,amount FROM sales FOR VERSION AS OF 'before_change' ORDER BY id;
SELECT id,amount FROM sales FOR VERSION AS OF 'dev' ORDER BY id;
SELECT name,type,snapshot_id FROM "sales$refs" ORDER BY name;
SELECT snapshot_id,parent_id,operation FROM "sales$snapshots" ORDER BY committed_at;
DELETE FROM sales WHERE false;
```

| 引用 | 初始 | dev 更新后 | main 删除并追加后 |
|---|---|---|---|
| before_change | S | S | S，订单 1、2、3、4，合计 20.00 |
| dev | S | D，订单 2 改为 7.60 | D，四行合计 21.00 |
| main | S | S，订单 2 仍为 6.60 | S → 删除 → 追加，订单 1、2、5，合计 20.90 |

沿 `parent_id` 看 D 和删除快照都以 S 为父。主分支的文件中，原规范下保留 A 区的两行，新规范下追加 C 区一行。更改分区没有给旧文件加上 id 分区。dev 的行按[行身份](row-lineage.md)核查，不能用 main 的返回数推断。

最后的恒假删除返回 0。命令没有更新计数时，比较对应引用前后的行和快照，不能填成零。连提交结果也丢失时，改走[只读核对](lake-publication.md#不确定提交)。用标签定位历史版本，不要把它交给写入语句，见[标签保护与并发限制](branches-and-tags.md#标签保护与并发限制)。

只清理本次创建且结论明确的对象。分别执行 `DROP BRANCH dev IN TABLE sales`、`ALTER TABLE sales EXECUTE drop_tag(name => 'before_change')`、`DROP TABLE sales`。若也完成版本对照，另执行 `DROP TABLE s` 和 `DROP TABLE t`。
