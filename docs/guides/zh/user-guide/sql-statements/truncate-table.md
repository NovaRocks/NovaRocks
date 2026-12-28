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

# TRUNCATE TABLE

[语句索引](README.md) · [语言规则](../sql-language/README.md) · [Iceberg 版本限制](../connectors/iceberg/README.md)

清空表的当前数据并保留表定义。需要只移除部分行时使用 DELETE。

**注意**　拥有 DELETE 权限即可清空整表。行过滤和列掩码不会保护不可见的行。只想删除可见行时先看 [DELETE 的两种身份对照](delete.md#按两种身份核对三笔订单)。有列掩码时 DELETE 也会拒绝，切勿改用 TRUNCATE。参见[行过滤与列掩码](../security/access.md#行过滤与列掩码)。

## 语法

```text
TRUNCATE TABLE table_name
```

本语法直接使用表名。追加 `@dev` 会报 `SYNTAX_ERROR`。只清空指定分支时，先按[分支对照](delete.md#清空一个分支并核对主分支)确认目标。执行前确认没有并发写入，核对目标名称和恢复需求。主分支的清空可能覆盖其他写入刚提交的文件。历史快照仍受保留策略影响。不要将清空当作不可恢复的物理擦除，也不要据此保证一定可以恢复。

成功的命令可能没有计数行。无计数与已知删除了零行是两种结果。用查询确认现状。

## 示例

本组示例按 [INSERT](insert-into.md) → [UPDATE](update.md) → [MERGE](merge-into.md) → [DELETE](delete.md) → [TRUNCATE](truncate-table.md) 串行执行。使用独占 REST Schema，将 demo_shop 换成你的名称。 本例假定没有过滤、掩码或其他写入者。先由能查看全部行的用户确认目标，只在本次演练的表上执行。

```sql
TRUNCATE TABLE lake.demo_shop.sales;
SELECT count(*) FROM lake.demo_shop.sales;
INSERT INTO lake.demo_shop.sales VALUES (5,500);
DELETE FROM lake.demo_shop.sales;
SELECT count(*) FROM lake.demo_shop.sales;
```

TRUNCATE 在此示例不返回数据行。随后 count 为 0。新写入 1 行后，不带 WHERE 的 DELETE 返回 1，最后 count 仍为 0。确认只剩测试对象后，依次删除 updates、sales 和本次新建的空 Schema。

## 相关操作

[DROP TABLE](drop-table.md) · [发布与恢复](../connectors/iceberg/lake-publication.md)
