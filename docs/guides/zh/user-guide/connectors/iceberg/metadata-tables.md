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

# Iceberg 元数据表

[记录一次追加的文件和快照](snapshot-audit.md)

[Iceberg 操作与版本](README.md) · [用户手册](../../README.md)

在表名后加 `$` 和元数据表名，用双引号包住整个名称。想知道谁引用了某次提交，可以先从 `"orders$snapshots"` 取快照 ID，再查 `"orders$refs"`。想知道哪些文件仍然有效，可以从 `"orders$files"` 查起。每条语句按它绑定的表元数据读取，并发提交可能改变下一条语句看到的结果。

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| `<tbl>$snapshots` | ✅ | snapshot 元信息 |
| `<tbl>$history` | ✅ | snapshot 历史 |
| `<tbl>$refs`（branches + tags） | ✅ | 引用及保留策略 |
| `<tbl>$manifests` | 有条件 | 所选 snapshot 的 manifest 列表。V1 表不支持 |
| `<tbl>$files` | ✅ | 所选 snapshot 的有效 data/delete 文件；用 `content` 区分 |
| `<tbl>$entries`（manifest entries） | ✅ | 所选 snapshot 的 manifest entries，包含 entry 状态 |
| `<tbl>$partitions` | ✅ | 对同一快照 `$files` 的所有有效文件聚合 |
| `<tbl>$all_data_files` | ❌ | 跨 snapshot 文件视图 |
| `<tbl>$delete_files` / `<tbl>$all_delete_files` | ❌ | 可通过 `$files.content` 筛选当前 delete 文件 |
| `<tbl>$properties` | ✅ | 表属性及保留键 |
| `<tbl>$metadata_log_entries` | ✅ | 保留的元数据日志和当前元数据文件 |
| `<tbl>$all_entries` | ✅ | 所有保留快照引用的不同清单中的条目 |
| `<tbl>$all_manifests` | 有条件 | 每个快照对清单的引用，V1 不支持 |
| `<tbl>$changes` | ❌ | 查看[按快照读取增量事件](table-changes.md)，先确认作业可读原始事件 |
| `<tbl>$position_deletes` | ❌ | |
| `<tbl>$all_files`（V3 统一视图） | ❌ | |

## 从目录追到具体文件

假设订单表 `lake.sales.orders` 已经有两次追加。先用当前用户列出可见的 Iceberg 表，再查看该表的格式、当前位置和快照。

```sql
SELECT table_schema, table_name
FROM lake.system.iceberg_tables WHERE table_schema = 'sales';

SELECT key, value FROM lake.sales."orders$properties"
WHERE key IN ('provider', 'format', 'format-version', 'location', 'current-snapshot-id');

SELECT "timestamp", file, latest_snapshot_id, latest_schema_id, latest_sequence_number
FROM lake.sales."orders$metadata_log_entries"
ORDER BY "timestamp";
```

没有快照时，属性 `current-snapshot-id` 返回字符串 `none`。默认排序规则的变换全部为 identity 时，`sort-order` 展示排序列。元数据日志包含当前文件，每条记录关联不晚于文件时间的最近一次快照切换。同一毫秒有多次切换时，取日志中第一条。一次修改表属性也会生成元数据文件，多条记录可能对应同一个快照。没有对应事实的快照、模式或序列号列为 NULL。时间列为 `TIMESTAMP(3) WITH TIME ZONE`。

```sql
SELECT path, count(DISTINCT reference_snapshot_id) AS snapshots_using_manifest
FROM lake.sales."orders$all_manifests"
GROUP BY path ORDER BY snapshots_using_manifest DESC;

SELECT status, snapshot_id, sequence_number, file_sequence_number, data_file.file_path
FROM lake.sales."orders$all_entries";

SELECT id, "$path", "$partition", "$file_modified_time"
FROM lake.sales.orders WHERE id = 7;
```

若两次追加的快照都引用第一份清单，`$all_manifests` 为它返回两行。`$all_entries` 只读这份清单一次，保留其中的删除条目。同一路径在不同清单出现时仍可返回多行。两张表都包括非当前分支保留的快照，过期清理后可能无法重建更早的历史。当前仍然有效的文件请查 `$files`。

显式选择隐藏列可以查看文件完整路径、按写入时分区规则生成的路径和对象实际修改时刻。前两列为 VARCHAR，修改时刻为 `TIMESTAMP(3) WITH TIME ZONE`，与快照提交时间可能不同。V3 还可查询[行级身份和更新序列号](row-lineage.md)。隐藏列不加入 `SELECT *`。如果源表已有同名业务列，该名称仍指向业务列。

## ✅ `<tbl>$snapshots`

列出表的所有 snapshot 与基本元信息。

```sql
SELECT * FROM "orders$snapshots";
```

| 列 | 类型 | 说明 |
| --- | --- | --- |
| `committed_at` | TIMESTAMP(3) WITH TIME ZONE | snapshot 提交时刻 |
| `snapshot_id` | BIGINT | snapshot ID |
| `parent_id` | BIGINT | 父 snapshot ID（root 为 NULL） |
| `operation` | VARCHAR | `append` / `overwrite` / `delete` / `replace` 等 |
| `manifest_list` | VARCHAR | manifest list 文件路径 |
| `summary` | `map(varchar, varchar)` | snapshot summary（写入行数 / 字节数 / 删除行数等） |

查一次追加的写入标记可用 `element_at(summary, 'novarocks.write.session.v1')`。缺键时保留未知，核对原始身份、目标引用和父快照请看[提交核对](lake-publication.md#只读检查一次追加)。

## ✅ `<tbl>$history`

列出"什么时候哪个 snapshot 变成 current"的时间线。

```sql
SELECT * FROM "orders$history";
```

| 列 | 类型 |
| --- | --- |
| `made_current_at` | TIMESTAMP(3) WITH TIME ZONE |
| `snapshot_id` | BIGINT |
| `parent_id` | BIGINT |
| `is_current_ancestor` | BOOLEAN |

`is_current_ancestor=true` 包括当前快照本身和沿父链可达的祖先。要核对其他分支，先读 `$refs` 中该分支的头，再按 `$snapshots.parent_id` 追溯。

## ✅ `<tbl>$refs`

列出表的所有 branch / tag。

```sql
SELECT * FROM "orders$refs";
```

| 列 | 类型 |
| --- | --- |
| `name` | VARCHAR |
| `type` | VARCHAR（`BRANCH` / `TAG`） |
| `snapshot_id` | BIGINT |
| `max_reference_age_in_ms` | BIGINT |
| `min_snapshots_to_keep` | INT |
| `max_snapshot_age_in_ms` | BIGINT |

## ✅ `<tbl>$files`、`<tbl>$entries` 与 `<tbl>$manifests`

`$files` 列出所选 snapshot 的有效文件，`content=0` 是数据文件，`content=1` 是 position-delete 文件，`content=2` 是 equality-delete 文件。需要删除文件统计时，按 `$files.content` 筛选并聚合。`$entries` 保留 manifest entry 的状态，可能包含已删除 entry；它与 `$files` 的有效文件集合不同。`$manifests` 列出该 snapshot 引用的 manifest。

```sql
SELECT content, COUNT(*) FROM "orders$files" GROUP BY content;
```

`$files.partition` 与 `$entries.partition` 使用同一个统一 ROW 布局：

- 字段按 **partition field ID 升序**排列。同一 ID 在不同 spec 中改名时仍是一个槽位，展示名取包含它的最新 spec；不同 ID 即使同名也保留独立槽位。名字只用于展示和 SQL 访问，不用于推断身份。
- 仅保留源列仍在当前 schema 中的字段。各文件按自身 spec 将值写入对应 ID 的槽位，缺少的字段为 NULL；ROW 的每个槽位均可空。若没有剩余分区字段（包括所有源列均已删除），不输出 `partition` 列。
- 展示名按 SQL 忽略大小写的比较规则保持唯一。先保留全部自然名字；同名组中 field ID 最大者保留自然名。其余字段按 ID 升序尝试 `<name>_<field_id>`，与任一自然名或已分配名冲突时，继续尝试 `<name>_<field_id>_1`、`_2`，直到唯一。例如 ID 1000、1001 均叫 `p`，而 ID 1002 自然名为 `p_1000` 时，1000 的展示名是 `p_1000_1`；若这个名字也被占用则继续消歧。
- 同一 ID/source 的 void 与非 void 定义兼容，取非 void 的有效 transform 和类型；两个非 void transform 或 source ID 冲突则报错。类型按当前 schema 的源列推导，保留合法类型提升。

没有所选快照时，`$files` 和 `$entries` 为空。

## ✅ `<tbl>$partitions`

按 `$files` 的有效数据文件和删除文件聚合。检查业务可见行数时，直接对原表执行 `count(*)`。例如一个三行的数据文件配有一条位置删除记录时，`record_count` 为 4，`file_count` 为 2，实际可见 2 行。

```sql
SELECT * FROM "orders$partitions";
```

| 列 | 类型 | 含义 |
| --- | --- | --- |
| `partition` | ROW | 有统一分区字段时按整个 ROW 分组，布局与 `$files.partition` 相同 |
| `record_count` | BIGINT | 文件声明的记录数之和 |
| `file_count` | BIGINT | 文件数 |
| `total_size` | BIGINT | 文件字节数之和 |
| `data` | ROW | 有可统计列时显示各列的上下界、NULL 和 NaN 数量，不含当前原值分区列 |

仍保留分区字段时，空输入没有分组，返回零行。没有分区字段时做全局聚合，空输入也有一行，`file_count` 为 0，两个求和结果为 NULL。分区规则变更后先检查是否还保留旧分区字段。

---

## 与 Spark / Trino 兼容性

NovaRocks 与 Trino 使用双引号包住整个 metadata 表名，例如
`SELECT * FROM "orders$snapshots"`。从 Spark 转写 `orders.snapshots` 时，用
`"orders$snapshots"` 作表名。

---

## 其他元数据表

以下 metadata table 尚未实现：

- `$all_data_files`：所有 snapshot 的数据文件并集。
- `$delete_files` / `$all_delete_files`：独立删除文件视图；当前 snapshot 的删除文件可查询 `$files.content`。
- `$position_deletes`：V2 position-delete 行展开。
- `$all_files`（V3）：跨 snapshot 的 data/delete 文件统一视图。

---

## 时间旅行的限制

时间旅行用于普通 Iceberg 表。下面的语句能通过解析，但 NovaRocks 分析阶段会拒绝对 metadata table 使用时间旅行。

```sql
-- 语法有效，但分析阶段拒绝对 metadata table 使用时间旅行
SELECT * FROM "orders$partitions" FOR VERSION AS OF 1234567890;

-- 按时间戳访问 metadata table 同样会被拒绝
SELECT * FROM "orders$refs" FOR TIMESTAMP AS OF TIMESTAMP '2026-05-01 00:00:00 UTC';
```
