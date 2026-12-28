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

**只在隔离副本上试验，V3 不可降级。** 确认 REST Catalog 可写，全部读写方、维护程序和增量消费者能处理 V3 及后续可能产生的删除向量。冻结其他写入，保留升级前的独立副本。时间旅行只能回读保留的历史数据，不能恢复旧的表格式。需要继续写 V2 时，先保留原表及可核对的分流方案。

V1 表也可以通过 `format_version` 请求更高的版本。先在隔离副本验证目录接受变更、代表性旧文件和历史快照能够按预期读取。仅使用内嵌清单列表的旧式 V1 快照在[元数据维护](maintenance.md#元数据维护的保留期与返回值)中受限。

在独占 Schema 中新建一张含数据的表。用授权的 Catalog 客户端从 LoadTable 记录表 UUID、格式版本、位置和当前快照 ID，并用 SQL 对照。

```sql
CREATE TABLE upgrade_orders (id BIGINT, amount INTEGER) WITH (format_version=2);
INSERT INTO upgrade_orders VALUES (1,100),(2,200);
SHOW CREATE TABLE upgrade_orders;
SELECT id,amount FROM upgrade_orders ORDER BY id;
ALTER TABLE upgrade_orders SET PROPERTIES format_version=3;
SHOW CREATE TABLE upgrade_orders;
SELECT id,amount FROM upgrade_orders ORDER BY id;
```

定义中的 `format_version` 应从 2 变成 3，表 UUID 和位置不变，前后都是 (1,100)、(2,200)。对照 LoadTable 的 `format-version` 字段，不能仅凭是否多出一条数据快照判断格式。升级不会把旧位置删除文件批量改写成删除向量。继续用[旧文件回读](deletion-vectors.md#-v2-position-delete)及下游实际读写测试确认兼容性。本例只覆盖 V2 升 V3。

在升级后的测试表上**分开执行**以下反例。第一条请求降级，第二条试图直接覆盖 Iceberg 保留键，都应拒绝。

```sql
ALTER TABLE upgrade_orders SET PROPERTIES format_version=2;
ALTER TABLE upgrade_orders SET PROPERTIES
  extra_properties=MAP(ARRAY['format-version'], ARRAY['2']);
```

`format_version` 是有类型约束的 SQL 属性，设为 DEFAULT 也会请求降到 2。每次拒绝后重做上面的定义、UUID 和两行数据核对，仍应为 V3。如果结果未知，保留证据并[核实提交](lake-publication.md#不确定提交)。验证结束且无人依赖时只删除本次新建的 `upgrade_orders`。

参见[按版本对照订单删除与分区变更](changes.md#同一笔删除在三个版本上有什么不同)。
