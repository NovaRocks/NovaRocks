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

# Iceberg 表格式版本

[Iceberg 操作与版本](README.md) · [用户手册](../../README.md)

[按版本选择操作](README.md#选择表版本) · [表属性](schema-evolution.md)

V1 表可以创建、追加和读取。不能用行级删除文件表达部分匹配的删除。V2 可读取位置及等值删除文件，支持写位置删除。需要 UPDATE、MERGE 或指定分支写入时使用 V3，先核对目标列是否可写。

```sql
CREATE TABLE orders_v2 (id BIGINT, amount INTEGER) WITH (format_version = 2);
```

## V3 的附加条件

| V3 能力 | NovaRocks 状态 | 章节 |
| --- | --- | --- |
| Row Lineage（`_row_id` / `_last_updated_sequence_number`） | ✅ | [row-lineage](row-lineage.md) |
| Deletion Vector（替代 V2 position-delete） | ✅ | [deletion-vectors](deletion-vectors.md) |
| Equality-delete 在 V3 下的语义保留 | ✅ | [deletion-vectors](deletion-vectors.md) |
| Default Value（`initial-default` / `write-default`） | ✅ | [default-values](default-values.md) |
| Variant 类型（读） | ✅ 顶层 | 含 shredded group；嵌套与 manifest Variant bounds 限制见 [variant](variant.md) |
| Variant 类型（写） | ❌ 数据写出 | INSERT / UPDATE / MERGE 与 `add_files` 拒绝；DV DELETE 等边界见 [variant](variant.md) |
| Geometry / Geography 类型 | ❌ | [data-types](data-types.md) |
| Timestamp_ns / Timestamptz_ns | 支持 V3 纳秒读写 | [data-types](data-types.md) |
| Unknown 类型 | ❌ | [data-types](data-types.md) |
| 分区变换 `void` | 有条件，检查实际写入 | [partitioning](partitioning.md) |
| Partition stats puffin（`partition-stats-blob`） | ❌ | [Puffin Blob 类型](deletion-vectors.md#puffin-中的删除向量和统计) |
| `content-checksum` on manifest entries | ❌ | [storage-and-fileio](../../storage/README.md) |

```sql
CREATE TABLE t (id BIGINT, v INT) WITH (format_version = 3);
```

> NovaRocks 中写指定 branch、UPDATE / MERGE 要求 v3；row lineage 随格式版本提供，无需额外开关。

## 版本升级

当前没有表格式升级命令，不能用普通表属性变更绕过版本约束。已有表若需升级，先核对其他读写引擎、现有快照、删除文件和行血缘要求，在支持目标版本的工具上评估迁移，再检查读写结果。

参见[按版本对照订单删除与分区变更](changes.md#同一笔删除在三个版本上有什么不同)。
