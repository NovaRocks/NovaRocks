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

# 用两次追加核对快照、文件和维护结果

[操作与版本](README.md) · [DDL](../../sql-statements/alter-table.md) · [提交结果](lake-publication.md)

这个练习只使用一张新建的 V2 表。准备一个可写的 REST Catalog，把 `demo_shop` 换成[本次独占的 Schema](../../sql-statements/create-schema.md)。保持连接的默认目录为 `lake.demo_shop`，确认里面没有 sales 表。历史对比依赖两个条件，引用还在保留期内，引用对应的文件仍能读取。

## 记录初始快照

```sql
CREATE TABLE lake.demo_shop.sales (id INTEGER, amount INTEGER)
WITH (format_version = 2, format = 'PARQUET');
INSERT INTO lake.demo_shop.sales VALUES (1,100),(2,200);
SELECT snapshot_id, operation FROM lake.demo_shop."sales$snapshots";
ALTER TABLE lake.demo_shop.sales EXECUTE create_tag(name => 'base_300');
```

记下这条 append 的完整 BIGINT 快照号，避免让表格软件或 JavaScript 浮点数损失末位。标签指向刚才的快照。查询快照清单时用双引号包括表名与后缀，列定义可直接用 SELECT 查看。对 `"sales$files"` 使用 DESCRIBE 可能报 TABLE_NOT_FOUND，即使 SELECT 能读到记录。

## 对比新增行、存活文件和结果

```sql
INSERT INTO lake.demo_shop.sales VALUES (3,300);
SELECT count(*), sum(amount) FROM lake.demo_shop.sales FOR VERSION AS OF 'base_300';
SELECT count(*), sum(amount) FROM lake.demo_shop.sales;
SELECT n.id,n.amount FROM lake.demo_shop.sales n
LEFT JOIN lake.demo_shop.sales FOR VERSION AS OF 'base_300' o ON n.id=o.id
WHERE o.id IS NULL;
SELECT file_format, content, record_count FROM lake.demo_shop."sales$files"
ORDER BY record_count;
SELECT count(*) FROM lake.demo_shop."sales$snapshots";
```

历史与当前分别为 (2,300)、(3,600)。将 `'base_300'` 替换为记下的不带引号的整数再查，历史结果应相同。新行是 (3,300)。本例的文件清单有两个 content 为 0 的 Parquet 数据文件，分别记录 1 行和 2 行，快照清单有两项。其他分布或写入设置可能产生更多文件。含删除文件时不能直接用物理行数代替查询行数。

这次按唯一非空 id 查出新增行。交换新旧表可以找删除行。通过 id 连接后用 `IS DISTINCT FROM` 比较列可找修改行。两个时点只给出净变化，期间插入又删除的行会漏掉。没有稳定键时要考虑重复行。要保留逐次发生的事件，先确认原始读取权限，再用 [table_changes](table-changes.md)。`$changes` 后缀不能替代它。增量写入例子见[分支试写和合并](changes.md)。

**如果第二次写入失去响应，就停在这里。** 先用[只读核查](lake-publication.md#只读检查一次追加)区分当前可见数据与原请求归属。下文整理和清理只用于已有确定结果的独占练习。

## 先看版本限制，再执行整理

下面第一条故意在 V2 上发起 UPDATE，应收到要求 V3 的拒绝。确认失败和行集后再逐条执行后续语句。客户端遇错会停止时请分开执行。

```sql
UPDATE lake.demo_shop.sales SET amount=0 WHERE id=1;
SELECT id,amount FROM lake.demo_shop.sales ORDER BY id;
ALTER TABLE lake.demo_shop.sales EXECUTE optimize;
SELECT id,amount FROM lake.demo_shop.sales ORDER BY id;
ALTER TABLE lake.demo_shop.sales EXECUTE optimize_manifests;
SELECT count(*),sum(amount) FROM lake.demo_shop.sales;
SELECT sum(amount) FROM lake.demo_shop.sales FOR VERSION AS OF 'base_300';
SELECT operation,snapshot_id FROM lake.demo_shop."sales$snapshots";
```

两次有序结果都应为 (1,100)、(2,200)、(3,300)。这次整理将两个小文件写成一个，指标依次是 2、0、1。整理清单还可能生成新快照，不要再按「最新一条」找初始写入。最后两次求和仍为 600 与 300。管理操作与逻辑数据变更的区别见[表过程](procedures.md)。

## 清理独占对象

确认没有消费者需要本次历史快照，且刚才的操作状态已确定。若保留表供其他练习使用，先约定标签的保留时间。

```sql
ALTER TABLE lake.demo_shop.sales EXECUTE drop_tag(name => 'base_300');
DROP TABLE lake.demo_shop.sales;
```

回到[清理 Schema](../../sql-statements/drop-schema.md)。删除标签后原快照可能在以后过期，不要依靠标签名恢复已被物理清除的文件。
