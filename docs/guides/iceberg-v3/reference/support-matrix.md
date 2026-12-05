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

# Iceberg v3 完整支持矩阵

> 按 Iceberg v3 spec 的能力域逐条列出。本表与 [`docs/guides/iceberg-v3/`](../) 各章节互相对应。
> 标记：✅ 已支持 / 🚧 部分支持 / ❌ 未实现。
>
> 内部更详细的实现状态（含代码入口、PR 编号）见 `NovaRocks Iceberg v3 完成度清单`（Obsidian / 项目内部）。

---

## 1. Catalog

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| Hadoop catalog（仅单写者测试；完整版本安装） | ✅ | [边界与限制](../catalog.md#hadoop-与-hive)、[ADR-0196](../../../adr/ADR-0196-hadoop-test-catalog-complete-version-installation.md) |
| In-memory catalog（仅测试） | ✅ | |
| REST catalog（spec 主推） | ✅ | 上游 REST 客户端负责会话，NovaRocks 发出全部变更请求并给出证据；鉴权只经角色本地身份（FE 用 `CatalogControl`，BE 用 `DataCredentialVending`，OAuth2 client credentials 或 Bearer）；SigV4、API key 等其他方式不支持。见 [Catalog 接入](../catalog.md) 与 ADR-0175 |
| AWS Glue catalog | ❌ | |
| Hive Metastore（HMS）只读兼容入口 | ✅ 读 / ❌ 写 | 读取外部写入的表、元数据表与时间旅行；列表含非 Iceberg 条目（名称与 Trino 一致，类型不区分）；DDL、DML、维护、ANALYZE、OPTIMIZE 和 MV 管理在副作用前拒绝。写入请使用 REST 或 Hadoop catalog，见 [Catalog 接入](../catalog.md)。 |
| Nessie catalog | ❌ | |
| JDBC catalog | ❌ | |
| Catalog credential vending（REST 透传 FileIO 临时凭据） | ❌ | |

## 2. 对象存储 / FileIO

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| 本地文件系统 | ✅ | |
| HDFS | ✅ | |
| S3 / S3-compatible（含 MinIO） | ✅ | |
| 阿里云 OSS | ✅ | |
| Azure Blob / ADLS Gen2 | ❌ | |
| Google Cloud Storage（GCS） | ❌ | |
| 腾讯 COS | ❌ | |
| 华为云 OBS | ❌ | |
| FileIO 加密（S3 SSE-KMS / SSE-C） | ❌ | |
| FileIO checksum（v3 `content-checksum`） | ❌ | |

## 3. Format Version

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| V2 表读 | ✅ | |
| V2 表写（INSERT / DELETE / UPDATE） | ✅ | |
| V3 表读（含 row-lineage / DV / equality-delete） | ✅ | |
| V3 表写（含 row-lineage 全链路） | ✅ | |
| V1 表创建与追加（CREATE TABLE / CTAS / INSERT） | ✅ | CTAS 要求 REST Catalog |
| V1 → V2 / V2 → V3 表升级 | ❌ | |

## 4. 数据类型

### 4.1 原始类型

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| boolean / int / long / float / double | ✅ | |
| string / binary / fixed | ✅ | |
| date / time / timestamp（毫秒/微秒） | ✅ | |
| timestamptz | ✅ | |
| decimal | ✅ | 含写入 + 比较 + cast |
| uuid | 读 ✅ / 写 ❌ | SQL 无 UUID 类型关键字；不写出 UUID 数据或等值键，ADD FILES 与普通键删除不因 uuid 全表拒绝 |
| timestamp_ns / timestamptz_ns（V3 纳秒） | ❌ | |
| unknown（V3 placeholder） | ❌ | |

### 4.2 嵌套类型

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| struct（含嵌套） | ✅ | |
| list | ✅ | |
| map | ✅ | |
| 复合类型 schema evolution（按 field-id） | ✅ | |

### 4.3 V3 新类型

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| variant（读） | ✅ 顶层 | 含 shredded；嵌套与 manifest bounds 限制见 [Variant](../variant.md) |
| variant（INSERT / UPDATE / MERGE 数据写出） | ❌ | Provider 提前拒绝，含只插入 MERGE |
| Variant 表 DELETE / TRUNCATE / equality delete | 有条件支持 | DV DELETE、元数据 truncate 与非 Variant 等值键；Variant 等值键拒绝 |
| variant shredding（`typed_value` 子树） | 顶层读 ✅ / 写 ❌ | `write.parquet.variant-shredding.` 属性拒绝 |
| variant default value（`initial-default` / `write-default`） | ❌ | |
| variant 在 partition spec / sort order / equality_ids | ❌ | spec 禁止；NovaRocks reject |
| variant predicate pushdown 到 parquet | ❌ | 当前在 BE 层 evaluate |
| geometry / geography（V3 空间类型） | ❌ | 读端 parquet `geometry` 物理类型解码 / 写端 WKB-EWKB 序列化 / `ST_*` 函数族都未做 |
| default value（`initial-default` / `write-default`） | ✅ | PR #79；DDL `DEFAULT <literal>` + 读端 backfill + INSERT 写端 fill |

## 5. Schema Evolution（DDL）

> Phase 2 收官（PR #86 / #88 / #89）：10 项全部 ✅。详见 [schema-evolution](../schema-evolution.md)。

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| ADD COLUMN（含嵌套 STRUCT 路径） | ✅ | PR #86；`src/connector/iceberg/catalog/schema_update.rs` |
| DROP COLUMN（含嵌套） | ✅ | PR #86 |
| RENAME COLUMN（含嵌套） | ✅ | PR #86 |
| 类型 widening（int→long / float→double / decimal precision↑ / date→timestamp） | ✅ | PR #86 |
| ARRAY / MAP 元素类型 widening | ✅ | PR #86；`<list>.element` / `<map>.key` / `<map>.value` |
| Column reorder（`ALTER COLUMN ... FIRST / AFTER / BEFORE`，含嵌套） | ✅ | PR #86 |
| `SET / DROP NOT NULL`（含 identifier-field 保护 + `novarocks.nullability.attested.*` 留痕） | ✅ | PR #86 |
| DDL 失败原子回滚（commit 冲突 3 次指数退避 10/100/500ms 重试） | ✅ | PR #88；retry 间隙 invalidate cache 强制重读 metadata |
| `ALTER TABLE … SET / UNSET TBLPROPERTIES`（含 denylist + IF EXISTS） | ✅ | PR #89；`novarocks.*` / `format-version` / Iceberg 内部键全部 reject |

## 6. 分区与分区演进

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| 分区写入：identity / bucket / truncate / year / month / day / hour | ✅ | |
| Partition evolution DDL（`ADD/DROP PARTITION COLUMN`） | ✅ | |
| 跨历史 partition spec 的扫描 | ✅ | |
| DELETE 跨历史 partition spec | ✅ | |
| OPTIMIZE 跨历史 spec（compact 到当前 spec） | ✅ | |
| partition transform `void`（V3） | ❌ | |
| partition stats puffin（V3）写入与消费 | ❌ | |
| partition spec 修复 / 等价合并 | ❌ | |

## 7. 读路径

### 7.1 文件格式

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| Parquet 读 | ✅ | |
| ORC 读 | ✅ | |
| Avro 数据文件读 | ❌ | spec 允许，主流不用 |
| Parquet 写 | ✅ | |
| ORC 写 | ❌ | |
| Parquet bloom filter index | ❌ | |
| Parquet page index | ✅ | 默认关闭；仅对已下推的 BOOLEAN/INT32/INT64 static predicate 做保守 pruning，缺失或不可比索引保持整页 |
| Parquet column index 跳过空 page | ❌ | |

### 7.2 Iceberg 扫描

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| 列裁剪 / 谓词下推（min/max + null counts） | ✅ | |
| Runtime filter（HashJoin → Scan） | ✅ | |
| V2 position-delete 扫描合并 | ✅ | |
| V3 deletion vector（Puffin）扫描合并 | ✅ | |
| Equality delete 扫描合并 | ✅ | |
| 隐藏分区扫描（partition transform 自动展开） | ✅ | |
| V3 row-lineage 元数据列读 | ✅ | |
| V3 row-lineage manifest first-row-id 继承 | ✅ | |
| double-stat 裁剪审计（manifest + parquet） | ❌ | |
| V3 partition stats puffin 入 planner 决策 | ❌ | |
| Iceberg sort order 入 planner（合并 sort） | ❌ | |

## 8. 时间旅行 / Branch / Tag / Snapshot

### 8.1 SQL 时间旅行

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| `FOR VERSION AS OF <snapshot_id>`（数字） | ✅ | PR #80 |
| `FOR TIMESTAMP AS OF '<ts>'`（epoch-ms 或字符串字面量） | ✅ | 表达式形式仍 reject |
| `FOR VERSION AS OF '<branch_or_tag>'` | ✅ | Trino SQL parser 直接保留字符串 ref，由 analyzer 解析 |
| 快照保留期读侧拒绝（拿过期 snapshot 报错） | ❌ | |

### 8.2 Branch / Tag DDL

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| `CREATE BRANCH [AS OF VERSION <id>]`（含 `IF NOT EXISTS` / `OR REPLACE` / `WITH SNAPSHOT RETENTION`） | ✅ | PR #80 |
| `DROP BRANCH [IF EXISTS]` | ✅ | |
| `CREATE TAG [AS OF VERSION <id>]`（含 `IF NOT EXISTS` / `OR REPLACE`） | ✅ | |
| `DROP TAG [IF EXISTS]` | ✅ | |
| `REPLACE BRANCH … AS OF VERSION <id>` | ✅ | 通过 `CREATE OR REPLACE BRANCH` 覆盖 |
| `FAST FORWARD <branch> TO <branch>` | ❌ | |
| `CHERRYPICK SNAPSHOT <id>` | ❌ | |
| `ROLLBACK TO VERSION <id>` / `ROLLBACK TO TIMESTAMP '<ts>'` | ❌ | |
| 写指定 branch（`t.branch_<x>` 形式：INSERT / UPDATE / DELETE） | ✅ | 要求 v3 row-lineage |
| Spark 风格 `t@<branch>` 写入语法 | ❌ | |
| MERGE INTO 写指定 branch | ❌ | |

### 8.3 Snapshot 生命周期

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| `parent-snapshot-id` / `summary` 正确记录 | ✅ | |
| `EXECUTE expire_snapshots` | ✅ | 保留期、分支与标签保留规则，可清理未使用的 schema/spec |
| `EXECUTE remove_orphan_files` | ✅ | 表根、保留期、完整有效文件名与发现根保护，支持 S3 兼容存储、本地文件系统及 HDFS |
| `EXECUTE optimize_manifests` | ✅ | 按首分区字段聚簇并按历史 spec 滚动写出，保留删除 manifest 与 v3 行谱系 |

## 9. Metadata Tables

列与空输入行为详见 [Metadata Tables](../metadata-tables.md)。

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| `$snapshots` | ✅ | 冻结 metadata 上的 snapshot 元信息 |
| `$history` | ✅ | snapshot 历史 |
| `$refs`（branches + tags） | ✅ | 引用及保留策略 |
| `$manifests` | ✅ | 所选 snapshot 的 manifest 列表 |
| `$files` | ✅ | 有效文件；按 `content` 区分 data/delete 文件 |
| `$entries`（manifest entries） | ✅ | 所选 snapshot 的 entry 及状态 |
| `$partitions` | ✅ | `$files` 的数据文件聚合视图；可选 `partition` ROW、可空 `record_count`/`total_size`、非空 `file_count`；无数据文件返回零行 |
| `$all_data_files` | ❌ | |
| `$delete_files` / `$all_delete_files` | ❌ | 当前删除文件可筛选 `$files.content` |
| `$metadata_log_entries` | ❌ | |
| `$position_deletes` | ❌ | |
| `$all_files`（V3 统一视图） | ❌ | |

## 10. 写路径 / DML

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| INSERT INTO（VALUES / SELECT） | ✅ | 零行结果跳过提交 |
| DELETE FROM（V2 position-delete + V3 DV 双路径） | ✅ | |
| UPDATE（MOR + UPDATE FROM source） | ✅ | PR #76 |
| OPTIMIZE TABLE（whole-table 重写） | ✅ | |
| MERGE INTO（matched UPDATE / matched DELETE / not matched INSERT） | ✅ | PR #78 |
| CTAS（写 Iceberg） | ✅ | 标准 REST staged create，格式版本 1–3，缺省 2。空结果发布一个空 append 快照 |
| REST 建表位置 | ✅ | CTAS 与普通 CREATE TABLE 共用显式位置、namespace 下唯一目录或 Catalog 分配规则。见 [DML](../dml.md) |
| 提交依赖验证、`commit.retry.*` 与有界 owned-object 清理 | ✅ | 见 [lake-publication](../lake-publication.md)；读依赖操作当前要求目标 ref 未变 |
| Lake publication unknown 人工核对 | ✅ | 见 [lake-publication](../lake-publication.md)：marker、target UUID、ancestry 三项同时为正才是 Published |
| TRUNCATE TABLE | ✅ | 仅清空目标 ref，保留 schema 和历史 snapshot |
| CDC sink（Flink-style 持续写入） | ❌ | |

## 11. 维护 / 治理

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| OPTIMIZE TABLE（whole-table） | ✅ | |
| OPTIMIZE 增量（仅小文件 / 仅 partition） | ❌ | |
| `EXECUTE expire_snapshots` | ✅ | 保留期、分支与标签保留规则，可清理未使用的 schema/spec |
| `EXECUTE remove_orphan_files` | ✅ | 显式语句扫描表根，非空表成功时返回五行指标 |
| `EXECUTE optimize_manifests` | ✅ | 聚簇重写数据 manifest，实际重写成功时返回四行指标 |
| REWRITE POSITION DELETES（v2→DV） | ❌ | |
| REWRITE DATA FILES BY SORT ORDER | ❌ | |
| 自动 maintenance 调度器 | ❌ | |

参数、保留期与文件回收边界见 [维护](../maintenance.md)。

## 12. Row Lineage（V3）

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| `_row_id` / `_last_updated_sequence_number` 元数据列读 | ✅ | |
| 非空 INSERT 实际分配 `first_row_id` 与 snapshot row range | ✅ | 包括未赋值历史 EXISTING 文件的首次分配 |
| DELETE 不分配新 `_row_id`（DV 合并保留语义） | ✅ | |
| MOR UPDATE 复用 `_row_id`，新行版本继承实际提交 | ✅ | `_last_updated_sequence_number` 写 NULL |
| OPTIMIZE 重写后保留每行 `_row_id`（写到 reserved field id `i32::MAX-107` / `-108`） | ✅ | PR #85 |
| `_row_id` 跨 snapshot 唯一性 invariant 测试（含 OPTIMIZE 后） | ✅ | PR #85（`iceberg_v3_row_lineage_uniqueness.sql`） |
| Branch / tag 切换 `_row_id` 一致性回归 | ❌ | |
| Cross-engine `_row_id` 一致性测试 | ❌ | 待 §17 cross-engine fixture |

## 13. Deletion Vector / Puffin

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| `deletion-vector-v1` blob 编解码 | ✅ | `novarocks/connector/iceberg/src/commit/puffin_dv.rs` |
| DV 写入（DELETE / MOR UPDATE/MERGE） | ✅ | v3 部分覆盖写最终 DV；完整覆盖逻辑移除 data file 及独占旧位置删除项，不新增 DV |
| DV 读取并应用到 scan | ✅ | |
| 多次 DELETE 合并到同一 DV blob | ✅ | |
| 跨 partition spec 的 DV 写入 | ✅ | |
| 同一 Puffin 中多个 DV blob | ✅ | 完整逻辑身份；单个 data file 至多一个存活 DV，逻辑移除不授权物理删除 |
| Puffin `apache-datasketches-theta-v1`（NDV） | ❌ | |
| Puffin `partition-stats-blob`（V3） | ❌ | |
| Puffin `bloom-filter-v1` | ❌ | |

## 14. 物化视图（NovaRocks 差异化）

### 14.1 已落地

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| Iceberg 受管 MV 定义与存储 | ✅ | REST catalog 的公开 View 保存定义与策略，私有 Iceberg 表保存结果和发布记录 |
| MV 全量刷新 | ✅ | 完整结果的快照同时发布数据、标准 `refresh-state` 和私有发布记录 |
| `REFRESH MATERIALIZED VIEW` 成功计数 | ✅ | 返回一行 `rows BIGINT` 和相同的 `updateCount`。跳过返回 0，分区替换按实际移除和写入的可见行计数 |
| 点名查询的 `GRACE PERIOD` 和 `WHEN STALE` | ✅ | 默认零宽限和 `INLINE`。已证明可服务的过时发布可在宽限内读取。无适用发布或宽限已过时，`FAIL` 返回 `VIEW_IS_STALE`。损坏记录返回原诊断 |
| MV 自动查询改写 | ✅ | 候选须使用当前定义版本且满足新鲜度和绑定要求。全计划核对同一读取选择的内容一致性 |
| 发布供外部读者使用的标准记录 | ✅ | 输出 Iceberg 标准 `refresh-state` 与公开 View 的策略属性，供理解相同记录约定的读者使用 |
| IVM —— Insert | ✅ | |
| IVM —— V2 position-delete | ✅ | |
| IVM —— V3 deletion vector | ✅ | |
| IVM —— Equality delete | ✅ | |
| IVM 回退到全量刷新 | ✅ | 在一次提交中发布 delete 和 append 快照 |
| IVM —— V3 row-lineage 行级 delete 复用 `_row_id` | ✅ | |
| IVM —— Schema evolution 安全 fallback | ✅ | |
| IVM —— Partition evolution | ✅ | |
| 投影 / 过滤 MV | ✅ | |
| 聚合 MV：SUM / COUNT / AVG / MIN / MAX | ✅ | |
| IVM —— MOR UPDATE | ✅ | PR #76 |
| IVM —— MERGE INTO（MOR） | ✅ | PR #78 |

### 14.2 缺口

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| NovaRocks 查询其他引擎创建的物化视图 | ❌ | 外来物化视图的查询接入由后续版本提供 |
| 其他引擎修改 NovaRocks 创建的物化视图 | ❌ | NovaRocks 负责写入公开定义与私有存储 |
| 多基表 JOIN 的 IVM | ❌ | |
| Window 函数 MV | ❌ | |
| 含 DISTINCT / 子查询的 MV | ❌ | |
| 跨 catalog 的 MV | ❌ | |
| MV 物化结果存到 Iceberg | ✅ | MV target 是 external Iceberg catalog 中的 Iceberg 表 |

升级前使用旧版本删除此前创建的 MV，随后用新版重建与刷新。[物化视图操作指南](../materialized-views.md#互通与升级)

## 15. SQL 语言特性（与 Iceberg 协同的部分）

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| SELECT / FROM / WHERE / GROUP BY / HAVING / ORDER BY / LIMIT | ✅ | |
| JOIN（INNER / LEFT / RIGHT / FULL OUTER / CROSS / SEMI / ANTI） | ✅ | |
| CTE（含 multicast） | ✅ | |
| Set operations（UNION / INTERSECT / EXCEPT） | ✅ | |
| 标量 / EXISTS / IN 子查询 | ✅ | |
| Window functions（基础） | ✅ | |
| GROUPING SETS / CUBE / ROLLUP | ✅ | |
| Recursive CTE | ❌ | |
| Lateral join | ❌ | |
| TABLESAMPLE | ❌ | |
| Stored procedure（Iceberg 系统过程） | ❌ | |
| UDF / UDAF / UDTF | ❌ | |
| PIVOT / UNPIVOT | ❌ | |
| QUALIFY | ❌ | |
| MATCH_RECOGNIZE | ❌ | |

---

> 此矩阵每次大版本合并后会同步更新，与各章节保持一致。如发现矩阵和章节正文冲突，**以章节正文为准**并提 issue。
