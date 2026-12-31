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

# 维护 / 治理

[全部过程的参数、结果和恢复前提](procedures.md) · [实际维护前后对比](snapshot-audit.md)

[Iceberg 操作与版本](README.md) · [用户手册](../../README.md)

Iceberg 表可压缩小文件、清理历史快照、回收孤儿文件、重写 manifest 和清空主分支。
以下维护操作均在原语句内执行。增量压缩和通用定时调度仍待支持。

| 能力 | 状态 | 备注 |
| --- | --- | --- |
| `ALTER TABLE ... EXECUTE optimize` | ✅ | 按 WHERE 和文件大小选取完整文件，返回三行指标 |
| `OPTIMIZE` 文件大小阈值 | ✅ | `file_size_threshold` 默认 100MB |
| `TRUNCATE TABLE` | ✅ | [清空主分支](../../sql-statements/truncate-table.md)，含不可见行，返回无计数的命令完成 |
| `EXECUTE expire_snapshots` | ✅ | 保留期、分支与标签保留规则，可清理未使用的 schema 和 partition spec |
| `EXECUTE remove_orphan_files` | ✅ | REST 与 Native Glue 表内扫描，按保留期与完整有效文件名集合判定 |
| `EXECUTE optimize_manifests` | ✅ | 聚簇重写数据 manifest，实际重写时返回四行指标 |
| [`rollback_to_snapshot`](procedures.md#rollback_to_snapshot) | REST | 把 main 切至保留中的快照，保留当前表定义 |
| [`drop_extended_stats`](procedures.md#drop_extended_stats) | REST | 解除表级扩展统计引用，返回成功轮列举数 |
| 独立 deletion-vector 压实 | 已退役 | `OPTIMIZE` 仍会应用所选数据文件上的删除 |
| 批量转换 V2 位置删除文件为 V3 删除向量 | ❌ | 与[升级表格式](format-versions.md#版本升级)分开判断 |
| `REWRITE DATA FILES BY SORT ORDER` | ❌ | |
| 自动 maintenance 调度器 | ❌ | |

语句按相应业务结果结算。取消或失败时，等待受[本地终止期限](../../administration/resources.md#本地终止期限)限制。
未退出的工作仍由原执行来源或回收器持有。快照过期的物理回收与元数据提交各自取证。

调整维护策略前核对 [`gc_enabled`](table-properties.md#gc_enabled) 和 [`maintenance_enabled`](table-properties.md#maintenance_enabled)。

## 先决定需要改动什么

见[从小文件到历史保留](lifecycle.md)，先确认哪些下游仍需要旧快照，清理后如何[判断可恢复的范围](recovery.md)。

普通表只有 [optimize](procedures.md#optimize) 接受 WHERE。只准备整理某个分区时，去掉条件会扩大候选范围，须停止并重新确认维护窗口。

| 现象 | 选用的操作 | 复查与停手条件 |
|---|---|---|
| 相同分区中积累了小数据文件 | optimize，`file_size_threshold` 是候选文件大小 | 对照行集、文件路径和重写数量。没有候选时先查分区和文件大小 |
| 数据文件合适，清单过多 | optimize_manifests，无业务筛选条件 | 比较清单数量与实际重写条目。不要据此宣称压缩了数据 |
| 历史快照过多 | expire_snapshots，检查时长、最少快照数和标签、分支 | 先保存所需 ID 并实际读回。失去最后引用后可能无法恢复 |
| 目录有疑似残留 | remove_orphan_files，独立的时长下限 | 必须能列举整个表根、读取所有引用并有删除权限。有共享前缀、长写入或提交未决时停止 |
| 已封存 Parquet 需要加入表 | [add_files](dml.md#登记已有-parquet-文件)，指定路径、格式和递归行为 | 先核候选路径、字段 ID 或名称映射与所有权。等待旧目录和原生产方清理同一前缀的在途任务结束，复查对象后再登记。登记后文件进入表的生命周期，切勿把源文件当成副本清理 |

### 用五笔订单核对一次维护

在独占 REST Schema 中选用新表，从[四笔订单](changes.md#分开核对三个引用)开始。本节独立建表，只建标签。确认拥有本表目录的读取、写入和维护权限，没有其他使用者，两个保留期下限均为默认 7 天。保存路径时对外隐去仓库地址。

```sql
CREATE TABLE sales (id INTEGER, amount DECIMAL(9,2), region VARCHAR)
WITH (format_version=3, partitioning=ARRAY['region']);
INSERT INTO sales VALUES (1,12.30,'A'),(2,6.60,'A'),(3,0.01,'B'),(4,1.09,'B');
ALTER TABLE sales EXECUTE create_tag(name => 'before_change');
INSERT INTO sales VALUES (5,2.00,'A');
SELECT id,amount FROM sales ORDER BY id;
SELECT name,type,snapshot_id FROM "sales$refs" ORDER BY name;
SELECT file_path,record_count FROM "sales$files" WHERE content=0 ORDER BY file_path;
```

原文件中 A 区两份，记录数分别为 2、1，B 区一份两行。标签指向前四行，main 多一笔 2.00。记录两个快照号。若输入不同，先解释差异再继续。

```sql
ALTER TABLE sales EXECUTE optimize;
SELECT id,amount FROM sales ORDER BY id;
SELECT name,type,snapshot_id FROM "sales$refs" ORDER BY name;
SELECT file_path,record_count FROM "sales$files" WHERE content=0 ORDER BY file_path;
SELECT id,amount FROM sales FOR VERSION AS OF 'before_change' ORDER BY id;
ALTER TABLE sales EXECUTE optimize;
ALTER TABLE sales EXECUTE optimize_manifests;
```

第一次整理返回重写 2、移除删除文件 0、新增 1。比较路径，B 区文件保留，A 区合为三行。当前仍是订单 1 至 5，合计 22.00，标签仍读到 1 至 4，合计 20.00。第二次三个指标均为 0。清单整理在本次环境重写 3 份清单、新增 1 份，实际数量以本次返回为准。

以下第一条**应因保留期过短被拒绝**。先确认本连接和 Catalog 下限，若已允许一天或更短，跳过它。后两条继续核对，不能通过缩短线上保留期消除错误。

```sql
ALTER TABLE sales EXECUTE expire_snapshots(retention_threshold => '1d', retain_last => 1);
SELECT id,amount FROM sales FOR VERSION AS OF 'before_change' ORDER BY id;
SELECT id,amount FROM sales ORDER BY id;
```

预期 `INVALID_PROCEDURE_ARGUMENT`，两组结果仍分别为四行、五行。如只进行常规演练，确认结果后执行 `ALTER TABLE sales EXECUTE drop_tag(name => 'before_change')` 和 `DROP TABLE sales`，到此结束。

### 哪些变化不能靠回读撤销

以下是一次单独的破坏性验证，范围只有临时表自己的独占前缀。管理员确认无读写者，并仅在测试请求中把相应最小保留期和过程阈值改为零。不要在共享表照做。

- 保留最近 1 个快照并保留标签。过期操作成功返回零行，元数据中的快照从 4 个减至 2 个。当前与标签仍分别可读五行、四行。返回零行不能解释为没有删除。
- 在该表目录放入一个本次创建、未登记的 8 字节对象。未授权的 HEAD 得到 403，有权限的 HEAD 能读到长度。一次孤儿清理返回扫描 16、有效 15、删除 1、删除 8 字节。同一授权身份随后 HEAD 得到 404。再次扫描删除数和字节数均为 0。两轮后都重新核对了两个引用的行集。
- 403 只说明该次读取被拒绝。删除过程失败时先保存错误、已报告的删除量和仍可用文件清单，不能假定它一次也没删。过期提交与文件清理分开核实，结论未定就按[原发布证据](lake-publication.md#不确定提交)停手。

只要旧快照和数据仍可读取，就可以[按版本查行](time-travel.md)，另建独占目标表，显式选择所需列并逐行对账。查询历史不会移动 main。也可在核对列兼容性后[切换原表快照](recovery.md#在原表切换快照)。CTAS 生成独立的表，两个操作都无法找回丢失的物理文件。

## Native Glue 基表

对有独立存储目录的测试表，可以按顺序执行下列操作。先检查结果和快照历史，再决定是否清理。最后两条可能永久删除文件。

```sql
ALTER TABLE lake.demo_shop.sales EXECUTE optimize;
ALTER TABLE lake.demo_shop.sales EXECUTE optimize_manifests;
SELECT snapshot_id, operation FROM lake.demo_shop."sales$snapshots";
ALTER TABLE lake.demo_shop.sales EXECUTE expire_snapshots(retention_threshold => '10d', retain_last => 2);
ALTER TABLE lake.demo_shop.sales EXECUTE remove_orphan_files(retention_threshold => '10d');
```

整理遇到并发写入时会重新检查待替换文件。分区定义发生变化时，若并发等值删除对原文件与新文件的作用范围不同，整理失败。确认没有未决提交后，可从新快照重新执行整理。清理日志报告残留时，应先核对当前引用和文件，再决定如何处理残留。

## 执行边界

- Frontend 的 governed Action 冻结语句开始时间、会话、准确表对象与 catalog generation，
  并通过原执行来源和表级活动闸门编排工作。语句结算时归还原查询许可。同表维护互斥，不同表可并行。
- Iceberg Connector 持有 catalog、快照、文件、提交与回收事实。取消停止启动尚未派发的工作；
  已交接的工作仍可能在语句结算后生效。提交区分 KnownUncommitted、KnownCommitted 与 CommitUnknown。
- 维护由本次语句授权。首次观察与其 StateStore Accelerator 已退役。并发提交仍依据 Catalog OCC，
  同表活动闸门约束本 FE 的维护。见 [ADR-0232](../../../../../adr/ADR-0232-statement-owned-maintenance-statistics-and-state-surfaces.md)
  与 [ADR-0243](../../../../../adr/ADR-0243-statement-authorized-iceberg-metadata-maintenance.md)。

## ✅ OPTIMIZE

```sql
ALTER TABLE orders EXECUTE optimize;
ALTER TABLE orders EXECUTE optimize(file_size_threshold => '1GB');
```

现有写法直接在原语句内执行；结果为 `(metric_name varchar, metric_value bigint)`，依次返回：

| metric_name | metric_value |
| --- | --- |
| rewritten_data_files_count | 实际重写的数据文件数 |
| removed_delete_files_count | 实际移除的删除文件数 |
| added_data_files_count | 实际新增的数据文件数；无已证明计数时为 NULL |

Trino `updateType` 为 `ALTER TABLE EXECUTE`，不填 `updateCount`；客户端须继续取到终页确认。
没有可重写文件时三项均为 0，也不产生新快照。`file_size_threshold` 使用 Trino 数据大小格式，
默认 100MB（100 × 1024 × 1024 bytes）。

- 没有挂靠删除且大于阈值的数据文件跳过。
- 当前 partition spec 内，某分区仅有一个且不带删除的候选文件时跳过；两个以上候选，或任一候选带删除，则重写该分区的候选文件。
- 遇到旧 partition spec 的候选文件时，全部候选文件重写；输入仍按各自的 spec 解释，输出使用当前 spec。
- 移除所选数据文件与已完全应用的删除文件。指向这些数据文件的悬挂 DV 随提交移除，不计入 `removed_delete_files_count`。
- 快照 `total-*` 从父快照扣除本次移除量并加上本次新增量；V3 `_row_id` 与 `_last_updated_sequence_number` 保留，不分配新 row ID。

读取、writer 和提交共用规划时冻结的文件组。规划前发现目标表已被替换时以 `TARGET_REPLACED` 拒绝。
每个提交轮次校验实际基准上的表身份、历史和移除条目。兼容的并发追加保留在表中。若待替换文件
获得新的位置删除或 DV，或必需移除的文件已不存活，提交会报冲突。
冻结的输出分区规范须在提交时仍为默认规范，规范变化时需重新运行 OPTIMIZE。
成功生成的 `replace` 快照从父链继承最近的统计登记，Puffin 副本保留 blob 原始来源。
旧快照过期与物理回收各自取证。见 [ADR-0251](../../../../../adr/ADR-0251-iceberg-maintenance-commits-by-operation.md)。

实现入口为 `novarocks/maintenance/tables/src/execution/rewrite_job/direct.rs`，
共享业务算法在 `novarocks/maintenance/tables/src/product.rs`，Iceberg 选择与提交在
`novarocks/connector/iceberg/src/distributed_rewrite/` 和
`novarocks/connector/iceberg/src/commit/selected_rewrite.rs`。
这些入口不构成全工作区或分布式验收完成证明。

普通列谓词必须覆盖每份 DATA 清单对应的完整分区，只有已删除条目的清单也参与判断。按路径或修改时间筛选时保留可能共享的删除文件。按分区整理时保留全局等值删除。跨分区规范重写期间，如果新的等值删除可能改变行的可见性，提交会报冲突。

## ✅ TRUNCATE

只在确认可以清空整表且其他写入已停止时执行。**DELETE 权限足以清空主分支全部数据，包括被行过滤隐藏的行。** 需要按可见范围删除时先看[三笔订单对照](../../sql-statements/delete.md#按两种身份核对三笔订单)。

```sql
TRUNCATE TABLE orders;
```

每次提交以实际 `main` 为基准，对存活条目应用恒真过滤。获胜轮次之前提交的追加被清空，之后的追加保留。
空表也产生一个 `delete` 快照。Trino 返回 `TRUNCATE TABLE` 和空的 `updateCount`。
结果未知时只裁定原请求，以免重发清空后来追加的行。

## 物化视图的维护边界

| 入口 | 授权与保护 |
|---|---|
| 直接在私有结果表或聚合状态表上执行表过程 | 受 MV 归属保护，拒绝操作。 |
| `ALTER MATERIALIZED VIEW … EXECUTE` | 在公开视图检查过程权限和 SELECT。手动过期遵守保留期下限，额外保护结果表当前发布的承载路径。 |
| `REFRESH MATERIALIZED VIEW` 发布后的内部过期 | 沿用刷新调用者的授权。按[刷新后的快照保留](materialized-views.md#刷新后的快照保留)逐表执行，无须另授手动过程权限。 |

手动过期从结果表当前快照沿整理快照的父边保护到发布所在的首份非整理快照。下游不会为上游保留旧存储。刷新后的自动过期只维护实际参与的目标。

维护在每张表上核对原对象。明确冲突才重算。提交结果未知时，在原控制允许的情况下核实一次。缺少证据时不重发、不回收。只有已确认移除快照才回收相关文件，回收失败可单独记录。原调用正常关闭且仍获授权时，即使结果表维护失败，状态表也可继续。

**旧 metadata 文件由 Iceberg 目录随提交轮转。** 这与快照过期、`maintenance_enabled`、公开视图文档版本相互独立。仅关闭自动过期不会阻止目录清理。读者固定的旧 metadata 文件若被删除，读取按原错误失败。

| 操作 | 结果表 | 聚合状态表 |
|---|---|---|
| 新建 | `extra_properties` 中显式的 `write.metadata.delete-after-commit.enabled` 和 `write.metadata.previous-versions-max` 分别生效，缺省开启清理并沿用 Iceberg 默认上限 100。 | 开启清理，独立采用默认上限。 |
| 替换视图并复用物理表 | 只覆盖本句显式指定的键，原先未设置的仍保持未设置。 | 复用时保持原样，实际替换布局才开启清理，保留自身上限。 |
| 修改视图属性或刷新 | ALTER 只改指定键。普通刷新、覆盖和内部重置保持原值。 | 不继承结果表的属性，按自身布局是否替换处理。 |

已有表不作批量迁移。开启清理后，目录按提交删除被挤出日志的文件，FE 不会重扫先前已离开日志的路径。

## 元数据维护的保留期与返回值

`expire_snapshots` 与 `remove_orphan_files` 都用语句开始时间减去 `retention_threshold`
确定截止时间。该参数默认 `'7d'`，两个过程各有独立的最小保留期，catalog 默认均为 7 天。
将下限写入[角色目录](../../configuration/catalogs.md)的 `catalog/<名称>.properties`。当前连接可用 Catalog 会话属性覆盖该下限。

| 过程 | Catalog 配置 | Catalog 会话属性 |
| --- | --- | --- |
| `expire_snapshots` | `iceberg.expire-snapshots.min-retention` | `expire_snapshots_min_retention` |
| `remove_orphan_files` | `iceberg.remove-orphan-files.min-retention` | `remove_orphan_files_min_retention` |

例如，catalog 名为 `lake` 时可执行
`SET SESSION lake.expire_snapshots_min_retention = '14d'`。
随后须传入至少 `'14d'` 的保留期；省略参数仍取 `'7d'`。参数短于有效下限会返回
`INVALID_PROCEDURE_ARGUMENT`。两个过程拒绝格式版本大于 3 的表与使用自定义
`write.location-provider.impl` 的表。仅含内嵌 manifest 列表的旧式 v1 快照经 SDK 读取时会报错。
HMS 为只读入口，三个过程在 MV 存储表上均拒绝执行。

三个元数据维护过程的结果均有 `metric_name varchar` 与 `metric_value bigint` 两列，
Trino HTTP 的 `updateType` 为 `ALTER TABLE EXECUTE`，省略 `updateCount`。
结果无行时仍声明列，省略 `data`。客户端须继续取到终页确认。

## ✅ 过期快照（`expire_snapshots`）

```sql
ALTER TABLE orders EXECUTE expire_snapshots;
ALTER TABLE orders EXECUTE expire_snapshots(retention_threshold => '14d', retain_last => 5);
ALTER TABLE orders EXECUTE expire_snapshots(retention_threshold => '14d', clean_expired_metadata => true);
```

- `retain_last` 至少为 1，省略时采用表属性 `history.expire.min-snapshots-to-keep`（默认 1）。
  首先按各 ref 的 `max-ref-age-ms` 选出保留的 ref。每个保留下来的分支按其
  `min-snapshots-to-keep` 和 `max-snapshot-age-ms` 保留祖先前缀，标签保留其指向的快照。
  未设分支覆盖时使用本次过程的保留数和截止时间。
  只有从保留 ref 不可达的快照才使用全局截止时间兜底。
- `clean_expired_metadata` 默认为 `false`。设为 `true` 后，同一次提交移除未被保留快照使用的
  schema 与 partition spec，保留当前 schema 与默认 spec。即使没有快照过期，也可以提交该字典清理。
- `gc.enabled=false` 时拒绝快照过期。快照过期提交确定成功后才回收只被过期快照引用的文件。
  文件回收失败记入日志和指标，已提交的快照过期仍然成功。提交结果未知时暂不回收。成功结果始终无行。

### 过期后的文件回收

确认提交后，原语句会继续核对当前快照、历史快照和统计文件的引用，再删除独占文件。第一次清理积压可能较久。可用 [`query_max_run_time`](../../configuration/session-usage.md#query_max_run_time) 限制整条语句的运行时间。取消或到期后停止派发新删除，已发出的请求仍可能生效。中途停止后不会自动续删。

**错开回收和旧文件登记。** 例如，FE A 读完当前引用后认定文件 F 可删，FE B 随后用 [`add_files`](dml.md#登记已有-parquet-文件) 把 F 重新登记，A 仍可能删除 F。即使两个 FE 分别使用 `s3://bucket/F` 和 `s3a://bucket/F`，也可能访问同一对象。请在所有 FE 和外部写者之间安排互不重叠的操作时间。删除结果未知时，把要登记的数据写到新的唯一地址。跨目录接管时，先停止并等候旧目录中覆盖相同前缀的回收任务结束。注销表无法撤回已发出的删除请求。确认源文件仍在且内容未变，待新目录确认登记成功后再恢复清理。

若日志出现 `committed metadata maintenance retains incomplete cleanup`，按表和操作定位 `Iceberg expiration reclamation exited`，查看失败阶段、类别、批次及未处理数。一次批量删除可能只成功了一部分。先核实对象是否存在以及当前所有快照和统计是否仍在使用它，再决定如何处理。不要按失败数直接补删。

有当前快照时，可用下方的 `remove_orphan_files` 处理表根内达到年龄条件且没有有效同名保护的残留。表根外、同名受保护或表已没有当前快照时，需要运维逐项核查。

## ✅ 回收孤儿文件（`remove_orphan_files`）

```sql
ALTER TABLE orders EXECUTE remove_orphan_files;
ALTER TABLE orders EXECUTE remove_orphan_files(retention_threshold => '14d');
```

仅显式 `ALTER TABLE ... EXECUTE remove_orphan_files` 授予下列扫描删除权限。Connector 用原维护操作
绑定的准确表对象及 catalog 授权列举该表根下的文件，遇表对象替换时拒绝继续。文件须同时满足以下条件才可删除。

- 文件修改时间严格早于截止时间。
- 文件名（路径最后一段）不在有效集合中。第一次删除派发前会收集当前 metadata JSON、metadata log、
  所有快照（包含无分支或标签指向的历史快照）的 manifest list、数据与删除 manifest、各 manifest
  存活条目引用的文件、表统计和分区统计，以及 `version-hint.text`。不同目录的同名文件同样受保护。
- 解析后的完整位置在已绑定表根内，保护集合依据当前元数据指针、元数据日志与全部可达引用构造。

S3 兼容存储采用递归列举。底层针对本地文件或 HDFS 的逐层列举逻辑不代表角色配置能启用相应文件系统，部署前先查[存储限制](../../storage/README.md)。后端已知无法提供所需修改时间与大小时，
在列举前返回 `NOT_SUPPORTED`。对已准入后端，缺少文件的时间或大小、列举或删除失败会返回
`ICEBERG_FILESYSTEM_ERROR`，缺失 manifest 返回 `ICEBERG_INVALID_METADATA`。

保留期应覆盖正常写入完成所需的时间。与 Trino 484 一样，即使 `gc.enabled=false`，本过程仍按
上述规则执行。只应扫描该表独占的目录，因为有效集合只包含该表的引用。若与其它表共享目录，
或写入在有效集合收集之后才发布早于截止时间的文件（例如外部引擎登记旧文件或提交迟到），
这些文件可能被删除。

无当前快照时直接成功，结果无行。其它成功扫描依次返回：

| `metric_name` | `metric_value` |
| --- | --- |
| `processed_manifests_count` | 读取并去重的 manifest 数 |
| `active_files_count` | 有效文件名数，不计 `version-hint.text` |
| `scanned_files_count` | 表根下列出的文件数 |
| `deleted_files_count` | 已确认成功删除的文件数 |
| `deleted_bytes` | 已确认删除的文件在列举时记录的字节数 |

完成候选检查、本地 I/O 准入和原通知后，在交给文件系统前取得本次删除授权。批删按每批授权，包括尾批。逐文件删除时，
即使文件在同一候选组中，也要逐次授权。取消或超期切断后不再交接后续调用。
已交接的删除仍可能等待网络准入或签名，之后仍可完成。若首批已确认，次批在交接后尚无回执，保留首批确认的文件数、
字节数与删除事实，同时标明次批结果未知。迟到回执不改写原终态。

重新提交前先看[原查询的分离日志](../../administration/metrics-migration.md#按查询定位)，核对实际删除结果。
重新执行时从新的表元数据和列举重新判断。详见 [ADR-0340](../../../../../adr/ADR-0340-query-failure-isolation-and-bounded-waits.md)。

## 提交与其他清理

普通表维护使用 [ALTER TABLE EXECUTE](procedures.md)。过期和孤儿清理均使用 `retention_threshold`，不接受 `older_than`。不能用 Spark 风格的 CALL 直接替换。

无表锚 CTAS 根扫描已退役，CTAS 改由原写会话和建表 operation 按准确对象清单清理。见
[ADR-0262](../../../../../adr/ADR-0262-iceberg-write-classes-and-exact-create-cleanup.md)。

### 与提交、必要 finalize 和精确清理的关系

精确 operation-owned cleanup 处理本操作 ledger 内、已证明归属且不再使用的对象，
不与扫描候选共用删除判据。Unknown 对象保持受保护；BE 已 seal 但 FE 未收齐清单时，
即使确定尚未提交，也只能报告回收未决，不能把 session 释放当作 cleanup Complete。

撤销旧删除权、保护提交引用和必要领域 finalize 是业务成功的前提；已证明安全的 GC
可交给监督者延后执行，携带原对象、访问能力、删除授权、容量及实际退出观察。
仅延后 GC 失败不翻转已完成业务；必要步骤失败则必须同时报告已有提交效果和业务未完成。

必要业务就绪不证明原清理 Future 已退出，也不证明对象库存已处置。原 receipt、失败原因、
operation/journal 与访问能力仍由同一稳定 Call/残留保管；GC 的 Pending 与实际 Observed
结果分开，不能为了返回成功而丢弃未退出的清理工作。相反，精确库存已经真正处置时，
历史清理诊断也不能单独把该责任永久留住。CTAS seal 必要 finalize 失败时不得继续最终 CREATE。

CTAS 在已证明未提交时清理本次 operation 拥有的对象。原请求和清理沿各自期限与预算运行，
超时后仍保留尚未确认的外部效果与对象。崩溃时产物留在表位置，当前路径不会在重启后重建清单。

### 发布、必要收尾与公开结果

REST 提交先构造请求并完成最后一次本地 I/O 准入，再领取本次变更授权并交给传输层。
只领取 journal 或等待准入时还没有交接。分离先胜则不会发送该请求，保留 KnownUncommitted。
交接后到冻结时仍无确定结果则保留 CommitUnknown，不能因取消或等待超时重发整个维护 SQL。
KnownCommitted 后推进必要 finalize；晚到取消不抹掉既有提交效果。NoOp 也不能冒充真实提交。

当前 Cleanup 原 Source 先保存 journal 的 disposition、Applied 与原失败原因，再形成 receipt；
后继 CPU 拒绝不能把已知提交/拒绝改写成 Unknown。必要 finalization 失败保留已有效果并报告业务
未完成；仅安全 GC 未完成不翻转已完成业务。错误公开投影须同时保留原失败与 publication 知识，
KnownUncommitted 只描述该 publication，不独自授予整条语句的重试许可。

### 实际资源与等待边界

Connector 异步 I/O 由原稳定 Source 与同 Root 的 metadata 能力推进，真正阻塞调用使用原
executor。普通 Full 可取消等待，不另起 pool 或把整个维护流程包进 block_on。取消或超时
不能代替实际退出；Unknown 继续保管 journal、对象与仍活数据，但已经退出的动作不再占原
运行位置。必要 finalize 与安全 GC 的完成分别取证，不能因空槽、NeededReady 或业务成功
宣布 cleanup Complete。

维护 Source 借原 active Root owner 的结果保管能力；Rewrite 计划与 begin 的初始依赖来自
同一实际 Connector/runtime，动态发现路由后先在同 Root 续接完整依赖事实，再开始该请求。
来源身份、generation、scope 与依赖完整性不授予计算或字节容量，也不要求 SDK 私有对象图报价。

同 Root 的实际 retained payload 累计使用原 Internal 结果字节预算；各段计算位置独立管理，
不因仍保留上段结果就继续占已退出的计算位置。buffer 复制/扩容前授权 old+new 的实际并存峰，
最后实际 alias 退出才退款；转移原件不重复收费。当前保留量加下一段所需空间超过原预算，且只能
等自己释放时，明确 typed Resource 拒绝，不丢弃 union、不逐段清零，也不隐含 spill。
Client 返回结果仍使用原 Client window。物理 CPU、Blocking 队列与 RPC transport 各沿原配置
背压，不能由结果窗口数推导 worker 数，也不新增每依赖域 cleanup 配额或最低线程公式。

共享 executor 的全部 worker 永久阻塞时，其它业务与结算也可能等待到各自原期限；本文不承诺
故障域独立执行位置或整进程内存上界。原 operation 继续持有未完成的退出观察、Unknown
或实际对象责任，直到对应事实已经处置。

## ✅ 重写 manifest（`optimize_manifests`）

```sql
ALTER TABLE orders EXECUTE optimize_manifests;
```

该过程只重写数据 manifest，保留删除 manifest 与现有数据文件。没有数据 manifest，或仅有一个
小于 `commit.manifest.target-size-bytes` 的数据 manifest 时，无需提交，结果无行。目标大小默认 8 MiB。
需要重写时，以数据 manifest 总长度除以目标大小并向上取整决定组数，最多 200 组。多组时按当前
partition spec 第一字段的有序值聚簇，缺少该字段或值为 NULL 的条目归第 0 组。各组按历史 spec
分别滚动写出 manifest，保留存活条目的原快照、序列与 v3 行谱系。提交生成 `replace` 快照。

实际重写成功时依次返回：

| `metric_name` | `metric_value` |
| --- | --- |
| `rewritten_manifests_count` | 被替换的数据 manifest 数 |
| `added_manifests_count` | 本次新增的 manifest 数 |
| `kept_manifests_count` | 本次保留的 manifest 数 |
| `processed_manifest_entries_count` | 本次重写处理的条目数 |

此过程无需参数。三个元数据维护过程均不开放 `WHERE` 与 分支写入后缀。

实现入口为 Iceberg Connector 的 `catalog_control/metadata_maintenance.rs`、
`catalog_control/orphan_files.rs` 及 `commit/snapshot_lifecycle_helpers/`。

## 已退役的 Spark 命名 CALL

Spark 命名的 Iceberg 维护 CALL，包括 `rewrite_position_delete_files`，返回 `PROCEDURE_NOT_FOUND`。
压缩数据文件使用 `ALTER TABLE ... EXECUTE optimize`，该操作仍会应用所选数据文件上的删除。

## 排序和定时维护

`optimize` 默认沿用表排序，也可用 `sorted_by` 临时指定顺序。文件阈值只影响小文件选择，有删除记录的文件仍可能被重写。不能用 `0B` 作为通用预演开关。先查 [`$files` 和 `$partitions`](metadata-tables.md) 了解文件数、删除文件和大小，再核对过程返回的计数。

普通表维护由外部调度器发起。一次执行的建议步骤如下。

1. 确认表名、当前快照、写入窗口和保留要求。核查标签、长期读取和其他引擎仍需使用的版本。
2. 选择一条维护语句。等待结果终页，记录查询 ID 和计数。不要让同一张表的多个清理操作重叠。
3. 核对操作后的文件、引用和代表性查询结果。发布状态未知时先按[发布结果](lake-publication.md)核实，避免重复清理。
