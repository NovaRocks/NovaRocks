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

# Iceberg 操作与格式版本

[两次追加与维护实操](snapshot-audit.md) · [逐项查表过程](procedures.md) · [按任务定位条件](#先确定读写条件)

[数据源](../README.md) · [创建第一张表](../../getting-started/first-iceberg-table.md) · [存储](../../storage/README.md)

先确定 Catalog，再看表版本。Iceberg REST 和原生 AWS Glue 都可读写基表。原生 Glue 支持行级变更、[文件整理和清理](maintenance.md)及 ANALYZE。文件登记、分支和标签变更仍限于支持这些操作的 REST 目录。Hive Metastore 提供只读兼容访问，可读取已有表、元数据和历史快照，变更或维护请求会被拒绝。列举出的名称也可能属于 Hive 表，详见 [Catalog 和认证](catalog.md)。

想实际操作一次，可用[三笔交易](changes.md)验证分支内试写、主分支合并和按标签回查。已有表需要排查慢查询时，先核实[分区规则](partitioning.md)和[文件清单](metadata-tables.md)。

[按名称查普通表属性](table-property-index.md) · [用 20,000 行对照目标文件和行组](table-properties.md#逐步验证)

## 查询已有 ORC 文件

普通 `SELECT` 可读取 Iceberg 快照内的 ORC 数据文件，包括同一快照中的 Parquet 文件。每个文件以清单登记的格式为准。查询历史快照或使用参数时也遵守以下限制。

| 读取内容 | 当前条件 |
|---|---|
| 标量 | 支持 Iceberg boolean、int、long、float、double、string、date、time、binary、fixed 和 uuid。按字段 ID 绑定，完全无 ID 时走名称映射。暂不支持 ORC 实列 decimal。 |
| 嵌套列 | 支持 struct、list 和 map。按父层内的字段 ID 处理改名、重排与类型提升，保留数组顺序、键值配对和父级 NULL。查询子字段时读取整个顶层列。因此同一根内有实存空结构、decimal、Variant 或 union 时，即使只读兄弟字段也会失败。其他顶层列可独立读取。 |
| 时间戳 | 支持有区与无区微秒时间戳，V3 另支持纳秒时间戳。列的单位、时区语义必须匹配。无区时间戳要求写者时区为 UTC 或未标注。1582-10-15 以前的日期和时间戳要求文件明确采用前推格里高利历。 |
| 行位置和身份 | `_pos` 从文件首行的 0 起算，跨条带连续。V3 读已存的行身份，缺失时按清单继承规则计算。 |
| 删除 | 按原文件位置应用 Parquet 位置删除和 Puffin 删除向量，按顶层键应用 Parquet 等值删除。键即使不在 SELECT 中也须可读。暂不支持 ORC 删除文件。见[删除限制](deletion-vectors.md)。 |
| 条带裁剪 | 顶层 boolean、int、long 列与文件类型相同且有可用筛选条件时，可按统计跳过确定不匹配的条带。统计缺失或不足时保留条带，仍逐行应用删除和过滤。 |
| 其他操作 | 变化窗口、专用扫描和写入不启用 ORC。建表、写出和文件登记的格式限制见下表。 |

读取 ORC 实列时按 Trino 484 解释负时间戳。例如，写入的无区时间戳 `1969-12-31 23:59:59.000001` 可能读成 `1970-01-01 00:00:00.000001`，与另一条纪元后的记录相同。按该读值筛选时两条都要保留。直接取自 identity 分区的列使用分区值。

例如旧文件缺少整个 `buyer` 列，而新 schema 为 `buyer.tier` 指定初值 1。父初值为 NULL 时，查询 `buyer.tier` 返回 NULL。父初值为 `{}` 时返回 1。如果文件中已有 `buyer`，只在有效的父行上补缺少的子字段。子字段取自 identity 分区时也受父级 NULL 约束。

写入时的纪元前小数秒可能与实际读值跨日。不能确定文件格式或时间语义时，相关统计不用于排除数据。元数据删除若无法证明完整匹配会报告提交冲突。外部表中带时区的纪元前非整秒默认值受目录编解码限制，仅读整数列也可能在加载表时失败。

## 选择表版本

下表针对普通 Parquet 数据和可写的 REST Catalog。表已有特殊列、分区或删除文件时，继续检查对应专题。用 `SHOW CREATE TABLE` 查看表定义，建表时可用 `WITH (format_version = 3)` 明确指定。

| 操作 | V1 | V2 | V3 | 条件和限制 |
|---|---|---|---|---|
| 建表、追加、查询 | 支持 | 支持 | 支持 | 先核对 [REST 建表方式](lake-publication.md#冲突与重新准备)。Glue 首次发布时写入完整快照。检查[类型](data-types.md)和目标列约束。 |
| 从已有文件登记数据 | 有条件 | 有条件 | 不支持 | [`add_files`](dml.md#登记已有-parquet-文件) 要求启用过程、非分区表和带字段 ID 的 Parquet 等条件。 |
| 删除 | 仅适用的元数据删除 | 可写位置删除 | 可写删除向量 | 有行过滤时走行级删除，V1 无法执行。有列掩码时拒绝。[无策略的主分支](dml.md#-delete-from)可在证明整文件匹配后移除文件引用。 |
| 更新、合并 | 不支持 | 主分支 | 主分支和命名分支 | V2 使用位置删除，V3 按文件合并删除位置。[UPDATE 和 MERGE](dml.md) 需要可写的目标类型，关联更新用 MERGE。 |
| 读取已有快照 | 按已有快照 | 按已有快照 | 按已有快照 | [时间旅行](time-travel.md)使用真实快照 ID 或引用名，保留期会影响可读性。 |
| 指定分支写入 | 不支持 | 不支持 | 有条件 | 先[创建分支](branches-and-tags.md)，在 `"t$refs"` 确认 dev 类型为 BRANCH 再写 `t @dev`。遇到 TAG 就停下，[并发更换引用有风险](branches-and-tags.md#标签保护与并发限制)。 |
| 列默认值、行血缘 | 不支持 | 不支持 | 有条件 | [字面量默认值](default-values.md)与[行血缘](row-lineage.md)分别影响读旧文件和追踪更新。 |
| 提升格式版本 | 可请求升级，须验证目录及旧文件 | 可升 V3 | 不可降级 | [升级示例](format-versions.md#版本升级)使用 SQL 属性 `format_version`，不能写保留键 `format-version`。 |

## 按任务查阅

- **同步订单**。先[读取窗口内的原始事件](table-changes.md)，再[更新目标、核实提交和下游进度](order-updates.md)。
- **治理与恢复**。从[整理文件与保留历史](lifecycle.md)查哪些操作可以做，误删时先[在新表核对旧版本](recovery.md)。
- **设计表**。核对[格式版本](format-versions.md)、[字段演进和表属性](schema-evolution.md)、[分区变更](partitioning.md)。含 Variant 的外部表要先看[读取与写出限制](variant.md)。
- **读写与诊断**。查看[变更语句](dml.md)、[删除向量](deletion-vectors.md)、[元数据表](metadata-tables.md)。快照查询使用 `"表名$snapshots"`，不能把 `snapshots` 当成下一层 Schema。
- **维护和发布**。压缩数据文件使用 [`ALTER TABLE … EXECUTE optimize`](maintenance.md#-optimize)。清理快照、孤儿文件和重写 manifest 各有不同的作用范围。遇到提交结果未知，按[发布和冲突处理](lake-publication.md)核对后再决定下一步。
- **视图**。检查[行数组展开的升级步骤](row-unnest-upgrade.md)、[物化视图刷新](materialized-views.md)和[时间语义变化对旧视图的影响](temporal-view-upgrade.md)。

## 表过程速查

只有普通表的 `optimize` 支持按完整文件限定范围。若只授权整理某些分区，不能删掉条件执行。

在可写的 Iceberg REST 表上使用 `ALTER TABLE 表名 EXECUTE 过程名`。带参数时，在过程名后加括号，例如 `ALTER TABLE lake.demo_shop.sales EXECUTE create_tag(name => 'before_load')`。这条语句会为当前快照创建标签，执行前请确认表已有快照且标签名可用。

| 要做的事 | 过程 | 执行前核对 |
|---|---|---|
| 合并小文件或整理清单 | `optimize`、`optimize_manifests` | 前者重写选中的数据文件，后者整理 manifest。对照[维护指标](maintenance.md)判断实际工作量。 |
| 清理历史或未引用的对象 | `expire_snapshots`、`remove_orphan_files` | 两者都可能删除文件。先核对[保留规则和并发写入](maintenance.md)，区分仍在引用的历史文件和尚未提交的文件。 |
| 登记已有数据 | `add_files` | 在 Catalog 中显式开启。核对[版本、分区和 Parquet 字段 ID](dml.md#登记已有-parquet-文件)，登记后文件受表的清理策略约束。 |
| 修改列或属性 | `move_column`、`set_column_not_null`、`unset_extra_properties` | 分别核对[列位置、已有空值和要移除的属性键](schema-evolution.md)。 |
| 保留或释放快照引用 | `create_tag`、`drop_tag` | 先查 `"表名$refs"`。删除[标签](branches-and-tags.md)后，该标签不再保护对应的快照。 |
| 切换 main 或解除扩展统计 | `rollback_to_snapshot`、`drop_extended_stats` | 仅 REST 普通表。详见[恢复与扩展统计](procedures.md#恢复与扩展统计)。 |

## 用三行数据核对维护参数

保留[首次读写](../../getting-started/first-iceberg-table.md)创建的表，在同一个客户端终端逐行执行。第二条有意触发错误。

```bash
sql "ALTER TABLE $T EXECUTE optimize(file_size_threshold => '0B')"
sql "ALTER TABLE $T EXECUTE optimize(file_size_threshold => 'abc')"
sql "ALTER TABLE $T EXECUTE optimize(sorted_by => ARRAY['region'])"
```

1. `0B` 是有效大小。本例只有追加，没有删除文件，三个计数都是 0。有删除记录时仍可能重写文件，详见[排序和定时维护](maintenance.md#排序和定时维护)。
2. `abc` 不能解析为大小，错误中含 `sql.admit.invalid_table_procedure_argument`。
3. `sorted_by` 只为这次整理指定文件内的排序。没有候选文件时三项计数仍为 0。

用 `sql "SELECT count(*), sum(amount) FROM $T"` 复核三行合计 600，完成后回到[清理步骤](../../getting-started/first-iceberg-table.md#清理)。

## 先确定读写条件

| 读者手上的信息 | 下一步 | 还需要核实 |
|---|---|---|
| 只知道 Catalog | [REST、AWS Glue 与 HMS](catalog.md) → [列举 Schema、表和字段](../../sql-statements/metadata.md) | 目录、对象存储和执行节点的访问条件分别核对。[Paimon](../paimon.md) 仍暂停读取 |
| 拿到建表定义 | [列映射](data-types.md) → [默认值](default-values.md) → [演进](schema-evolution.md) | 新建使用 Parquet。ORC、AVRO 建表仍受限。`sorted_by` 控制文件内顺序。查询 ORDER BY 不会设置文件排序 |
| 打算删改行 | [变更与版本对照](../../sql-statements/mutation-checks.md) → [删除文件](deletion-vectors.md) → [行血缘](row-lineage.md) | V1 要证明整文件命中，V2 可按文件路径和位置删除，V3 需核对删除向量与已有删除记录，更新时检查行标识和最后更新序号 |
| 知道某次发布或快照 | [分支和标签](branches-and-tags.md) → [时间旅行](time-travel.md) → [逐文件核实](metadata-tables.md) | 保留历史还需要保留关联的数据和删除文件。整理前后用同一业务查询对照 |
| 需要估计行数和分布 | [SHOW STATS](../../sql-statements/show-stats.md) → [ANALYZE](../../sql-statements/analyze.md) | 列统计的空项、统计发布和文件级行数含义不同 |
| 想复用查询 | [普通视图和结果表](../../sql-statements/views.md) → [物化视图](materialized-views.md) | 普通视图读取源查询。物化视图还要核对存储扩展、刷新、过期策略和改写条件 |

### 视图数据不一致时

先在同一目录读基表和普通视图，再查询物化视图以及 [system 中的状态](../../sql-statements/system-tables.md)。基表发生追加时，INLINE 可以回到源查询，因此结果最新也不能证明存储已经刷新。过期且设置 FAIL 的定义可能拒绝读取。保存刷新前后源表版本、刷新返回值和实际行集。只有实际计划使用该存储时才判定命中了改写。定义漂移或依赖变化时按[物化视图处理流程](materialized-views.md)重新核对可用性。
