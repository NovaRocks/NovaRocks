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

# 从预览、执行计划和快照核查一次变更

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

一次成功的变更可能没有匹配行，也可能改变多个文件。下面用两张小表分别判断业务上的行数和存储层的变化。两节各用一个全新、独占、可写的 Iceberg REST Schema。把每节里的 `demo_shop` 换为对应的新名称，确保没有其他写入。

## 先识别不会被条件选中的行

```sql
CREATE TABLE lake.demo_shop.sales (id INTEGER, amount INTEGER) WITH (format_version=3);
INSERT INTO lake.demo_shop.sales VALUES (1,100),(2,200),(3,NULL);
SELECT id,amount,amount+10 AS after_change
FROM lake.demo_shop.sales WHERE amount < 150 ORDER BY id;
UPDATE lake.demo_shop.sales SET amount=amount+10 WHERE amount < 150;
UPDATE lake.demo_shop.sales SET amount=amount+10 WHERE amount < 0;
SELECT id,amount FROM lake.demo_shop.sales ORDER BY id;
```

预览只选中 (1,100,110)。订单 2 不满足条件，订单 3 的比较结果为 NULL。第一次更新返回 1，第二次返回 0。现在是 (1,110)、(2,200)、(3,NULL)。用 `amount < 0` 找不到缺失金额，单独使用 IS NULL。

```sql
SELECT id,amount FROM lake.demo_shop.sales WHERE amount IS NULL;
EXPLAIN DELETE FROM lake.demo_shop.sales WHERE amount IS NULL;
DELETE FROM lake.demo_shop.sales WHERE amount IS NULL;
DELETE FROM lake.demo_shop.sales WHERE amount IS NULL;
SELECT id,amount FROM lake.demo_shop.sales ORDER BY id;
SELECT operation FROM lake.demo_shop."sales$snapshots" ORDER BY committed_at;
```

预览只有订单 3。这个例子的计划中出现 `RowLevelDelete` 和 `DeletionVector`，表示需要行级处理。两次删除返回 1 和 0。最终保留订单 1 和 2。快照可以观察到 append、overwrite 和 delete。零行更新和重复删除没有额外产生同等数量的快照。文件数受文件布局和删除文件影响，不能直接当作业务行数。

## 为什么同一张 V1 表可以整表删除

另选一个空 Schema。将两行一起写入 V1 表。先解释删除全部行的语句，再检查表是否发生变化。

```sql
CREATE TABLE lake.demo_shop.sales (id INTEGER, amount INTEGER) WITH (format_version=1);
INSERT INTO lake.demo_shop.sales VALUES(1,100),(2,200);
EXPLAIN DELETE FROM lake.demo_shop.sales;
SELECT count(*) FROM lake.demo_shop.sales;
DELETE FROM lake.demo_shop.sales;
SELECT count(*) FROM lake.demo_shop.sales;
SELECT operation FROM lake.demo_shop."sales$snapshots" ORDER BY committed_at;
```

这里计划显示 `TableDelete`。普通 EXPLAIN 没有执行删除，第一次计数仍是 2。实际删除返回 2，第二次计数得到 0。历史中可看见 append 和 delete。

在执行删除之前，单独试验 `EXPLAIN DELETE FROM lake.demo_shop.sales WHERE id=1`。本例的文件不能整体移除，需要逐行删除，V1 会报 `NOT_SUPPORTED`。不同文件布局可能改变能否证明整文件匹配。即使计划能执行，也要先复核实际谓词与目标。

## 结束与排查

两节演练结束后分别删除自己的 sales 表和 Schema。若请求超时或客户端没有读完最终响应，先保存查询 ID，按[发布结果核实方法](../connectors/iceberg/lake-publication.md)检查快照与目标行。不能因为重复删除返回 0 就证明第一次已经成功。其他并发写入也可能改变匹配行。
