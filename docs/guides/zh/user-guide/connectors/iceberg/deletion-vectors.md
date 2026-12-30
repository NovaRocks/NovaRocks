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

# 删除向量、位置删除、等值删除与 Puffin 文件

[Iceberg 操作与版本](README.md) · [用户手册](../../README.md)

排查删除后的可见行时，先看表版本和[有效文件](metadata-tables.md)。V3 用 Puffin 文件中的删除向量（DV）记录行位置，也能读取已有的位置删除和等值删除文件。Puffin 还可以保存列统计，单看扩展名无法判断其用途。

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| `deletion-vector-v1` blob 编解码 | ✅ | `novarocks/connector/iceberg/src/commit/puffin_dv.rs` |
| DV 写入（DELETE / MOR UPDATE） | ✅ | |
| DV 读取并应用到 scan | ✅ | |
| 多次 DELETE 合并到同一 DV blob | ✅ | |
| 跨 partition spec 的 DV 写入 | ✅ | |
| 同一 Puffin 中多个 DV blob | ✅ | 按精确逻辑身份跟踪，单个 data file 至多一个存活 DV |
| V2 position-delete 写入 | ✅ | |
| V2 position-delete 读取合并 | ✅ | |
| Equality delete 读取合并 | ✅ | |
| Puffin `apache-datasketches-theta-v1`（NDV） | ✅ | 用于估计列中不同值的数量 |
| Puffin `partition-stats-blob`（V3） | ❌ | |
| Puffin `bloom-filter-v1` | ❌ | |

---

## ✅ V3 Deletion Vector

### 编解码

一个 DV 对应一个数据文件。每个行位置的高 32 位决定分段，低 32 位写入该段的 Roaring 位图。因此一个文件可以有多个位图分段。编码依次写入大端长度、魔数、分段数量和各段的键与位图，末尾用 CRC32 校验长度前缀之后的正文。

实现入口：`novarocks/connector/iceberg/src/commit/puffin_dv.rs`。

### 写入

V2 主分支的 UPDATE 和 MERGE 用位置删除标记旧行，覆盖整个文件时仍保留这些位置。插入新行无需删除记录。升级格式前，先确认下游能同时处理已有位置删除文件和后续的删除向量。

V3 DELETE 与 MOR UPDATE/MERGE 的删除效果按文件合并本次与旧删除位置。并集未覆盖整个数据文件时，保留该文件并写一个最终 DV：

```sql
DELETE FROM orders WHERE id IN (1, 2, 3);
-- 部分覆盖对应 data file 时：最终 DV 合并这些位置与旧删除位置
```

若并集完整覆盖数据文件，则逻辑移除该数据文件及它独占的旧位置删除项（含旧 DV），不新增 DV；这是同一 MOR 物化路径，也适用于 DELETE。共享 Parquet 删除文件、其他 Puffin blob 与 equality-delete 的引用仍保留。见 [ADR-0228](../../../../../adr/ADR-0228-iceberg-position-delete-materialization.md)。

部分覆盖时，同一个 data file 的旧 DV 与新增删除位置合并为一个存活 DV。物理 Puffin 可以承载多个 blob，
不能按文件路径把它们当成同一个逻辑条目。

### 多 blob 的身份与清理

一个 DV 条目的身份为：Puffin 路径 + `content_offset` + `content_size_in_bytes` + referenced data file。
同一 data file 同时至多有一个存活 DV；不同 data file 的 DV 可以位于同一个 Puffin。
manifest EXISTING/DELETED 和依赖验证使用完整逻辑身份，保留原 data/file sequence、spec 和分区事实。

例如 Puffin 中有 A、B 两个 data file 的 DV，DELETE 替换 A 的 blob 时，B 的 blob 继续存活。
动态分区覆盖或维护重写移除 A 的 data file 时，也显式移除 A 的精确 DV，不能留下悬空引用；
这些操作均不授权删除承载 B 的 Puffin。快照摘要按逻辑 blob 字节和成员数计数，不能把整个物理
Puffin 的大小重复算给每个 DV。

物理清理只处理操作实际拥有且不再被保留发布引用的对象；外部引擎写出的对象永不纳入该清理登记。
已提交历史引用与年龄窗仍约束 GC，CommitUnknown 时全部对象保留。
清理结果与提交证据分开，见 [lake-publication](lake-publication.md)。

### 跨 partition spec 写入

partition evolution 后，DV 仍能正确指向各 partition 的 data file（按 partition spec id 路由）。

## ✅ V2 Position-delete

V2 表需要逐行删除时，`DELETE` 写出位置删除文件。扫描时通过数据文件路径和行位置 `(file_path, pos)` 排除对应行。主分支上能证明匹配整个文件的删除也可以直接移除文件引用。

V3 表仍可读取已有的位置删除文件。从 V2 [提升表格式版本](format-versions.md#版本升级)不会自动把旧的位置删除文件转换为删除向量。

## ✅ Equality-delete

等值删除按指定列的值匹配行。例如，流式写入程序可以为某个订单号写入一条删除记录。NovaRocks 读取时会将适用的等值删除记录与数据行合并。`DELETE` 不生成等值删除文件。只有启用开发控制的构建才注册 `add_equality_delete` 表过程，正式构建无法调用该过程。

读取 ORC 和 Parquet 数据文件时，NovaRocks 按 Iceberg 字段 ID 匹配 Parquet 等值删除文件中的键。即使查询没有输出键列，匹配的行也会被过滤。重命名或将 `INTEGER` 提升为 `BIGINT` 不会改变原字段 ID。位置删除文件使用 Parquet，V3 删除向量使用 Puffin。暂不支持 ORC 格式的删除文件。

等值删除键须为支持的顶层基本类型。Iceberg 禁止使用浮点键。若外部等值删除文件引用了 `REAL` 或 `DOUBLE` 字段，查询会报告数据错误。开发构建中的 `add_equality_delete` 也会拒绝这两种键，不提交快照。普通浮点列仍可读取，也可从 `REAL` 提升为 `DOUBLE`。

## Puffin 中的删除向量和统计

Puffin 文件可以承载不同用途的内容。遇到 `.puffin` 后缀时，先区分删除语义与统计信息。

| 内容 | 用途 | 怎样核实 |
|---|---|---|
| V3 删除向量 | 标记数据文件中已删除的位置 | 查 [`$files`](metadata-tables.md) 中的 content、file_format、引用文件、偏移和大小，再检查可见行 |
| `apache-datasketches-theta-v1` | 列的不同值数量估计 | `ANALYZE lake.demo_shop.sales` 可为适用列产生统计。`SHOW STATS FOR lake.demo_shop.sales` 查看当前可用的估计，精确计数用 `count(DISTINCT …)` |
| `partition-stats-blob`、`bloom-filter-v1` | 分区或成员信息 | 当前没有用这些 Puffin 负载启用额外裁剪的用户选项。可核对分区、文件统计和实际扫描量 |

`ANALYZE` 会执行计算并可能发布统计。统计值缺失或仍来自旧文件时，先检查快照及适用范围。删除向量必须在读路径上正确应用，不能通过删除 Puffin 文件来清空统计。

参见[按版本对照订单删除与分区变更](changes.md#同一笔删除在三个版本上有什么不同)。
