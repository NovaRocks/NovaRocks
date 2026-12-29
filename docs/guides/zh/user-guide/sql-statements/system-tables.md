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

# 系统表和目录信息

[元数据与会话](metadata.md) · [语句索引](README.md) · [查询管理](../administration/queries.md)

`system` 是内置只读 Catalog。每个 Catalog 的 `information_schema` 限于该目录。下列字段按 `system.information_schema.columns` 的列序列出，查询时用完整的 `catalog.schema.table`。表存在不表示有数据，也不保证用户可以看到所有对象。

## 查列时先缩小范围

```sql
SELECT column_name, data_type
FROM system.information_schema.columns
WHERE table_schema = 'runtime' AND table_name = 'nodes'
ORDER BY ordinal_position;
```

第一项是 `node_id varchar`，第四项是 `coordinator boolean`。这是本机目录的例子。要查外部表，替换 Catalog、Schema 和表名，尽量提供等值过滤。跨库枚举列可能逐表访问远端元数据，`LIMIT` 不能保证减少这些访问。普通 EXPLAIN 不抓取运行快照。

Iceberg 的 `information_schema.columns` 和 `system.jdbc.columns` 逐表列举时，某张基表加载或解释失败可能缺整张表。先用 [SHOW TABLES](show-tables.md) 查名字，再用 [SHOW COLUMNS](show-columns.md) 或 [SHOW CREATE TABLE](show-create-table.md) 取该表的原始诊断。空结果也可能来自当前目录、过滤或权限，不能据此重建表。

## 运行和元数据

### system.metadata.materialized_views

`freshness` 显示应用宽限前的状态。定义和策略的来源一起判断。已知变化为 `STALE`，没有已知变化但有不可比较的来源为 `UNKNOWN`，全部可证未变为 `FRESH`。

`last_fresh_time` 在仍然新鲜、没有发布或可证从未新鲜时为 NULL。能确定首次变化时显示所有来源中最早的变化时间，包括上游物化视图的输入。证据不完整或状态未知时使用本视图该次刷新的开始时间。这个值不用于重算[宽限](../connectors/iceberg/materialized-views.md#点名读取与查询改写)。

`catalog_name varchar`、`schema_name varchar`、`name varchar`、`storage_catalog varchar`、`storage_schema varchar`、`storage_table varchar`、`freshness varchar`、`last_fresh_time timestamp(9) with time zone`、`comment varchar`、`definition varchar`。

### system.runtime.materialized_view_states

查看可管理性、依赖和上次刷新情况。

`catalog_name varchar`、`schema_name varchar`、`name varchar`、`last_refresh_time timestamp(3) with time zone`、`last_refresh_rows bigint`、`manageability varchar`、`manageability_reason varchar`、`base_tables array(varchar)`、`upstream_materialized_views array(varchar)`、`target_uuid varchar`、`data_eligibility varchar`。

### system.runtime.materialized_view_storage_orphans

查疑似失去归属的存储，不能据一行结果直接删表。

`catalog_name varchar`、`schema_name varchar`、`table_name varchar`、`storage_kind varchar`、`table_uuid varchar`、`owner_storage_uuid varchar`、`owner_storage_table varchar`、`reason varchar`。

### system.runtime.nodes

区分 FE、BE 和登记状态。成员还需通过 Catalog 核验才能接收相关任务。

| `state` | 含义 |
|---|---|
| `active` | 可以接收新任务 |
| `shutting_down` | worker 已开始[平滑下线](../administration/lifecycle.md#平滑下线一台-worker)或停机排空，不再接收新任务 |
| `inactive` | 登记仍在，但心跳失败或尚未满足放置条件 |

这是 FE 最近一次心跳看到的状态。停机很快时，可能来不及出现 `shutting_down`。查询系统表本身需要可用的 worker，最后一台 worker 下线时改用 FE 的 `GET /novarocks/v1/workers`。

`node_id varchar`、`http_uri varchar`、`node_version varchar`、`coordinator boolean`、`state varchar`。

### system.runtime.queries

按原查询 ID 取当前状态、阶段用时和错误，结束记录会过期。`resource_group_id` 在准入器接收申请前为 NULL，
接收后按实际分段显示[所选组路径](../administration/resources.md#按查询-id-排查拒绝)，组名和语句文本都可能含敏感常量。

`query_id varchar`、`state varchar`、`user varchar`、`source varchar`、`query varchar`、`resource_group_id array(varchar)`、`queued_time_ms bigint`、`analysis_time_ms bigint`、`planning_time_ms bigint`、`created timestamp(3) with time zone`、`started timestamp(3) with time zone`、`last_heartbeat timestamp(3) with time zone`、`end timestamp(3) with time zone`、`error_type varchar`、`error_code varchar`。

`state` 与查询详情、客户端新取到的分页使用同一份记录。

| `state` | 含义 |
|---|---|
| `QUEUED` | 已提交，语句尚未领取运行名额。包括等客户端首次取页、在资源组中排队，以及刚获准还没领取的片刻 |
| `WAITING_FOR_RESOURCES` | 已领取名额，正在分析、读取表的元数据，或等待足够的 worker。慢目录也会停在这里，不能只凭它断定缺机器 |
| `PLANNING` | 正在生成执行计划 |
| `STARTING` | 计划已就绪，正在启动 worker 上的任务 |
| `RUNNING` | FE 已看到任务开始执行，或不需要任务的命令已开始执行 |
| `FINISHING` | 执行已成功，正在交付最后的结果 |
| `FINISHED`、`FAILED` | 已结束。取消的查询也是 `FAILED`，原因看 `error_code` |

写入、刷新和 `ANALYZE` 也可能在规划后才等 worker，这时会从 `PLANNING` 回到 `WAITING_FOR_RESOURCES`。
`started` 是首次开始规划的时刻，没有规划步骤的命令取开始执行的时刻。`planning_time_ms` 是各次规划用时之和，不含等待 worker 的时间。

客户端重取同一个 `nextUri` 时，返回的仍是原来那一页，其中的状态不更新。例如下面两行来自同一个查询：

```text
GET .../executing/<id>/<slug>/3   state=WAITING_FOR_RESOURCES   重取第 3 页，结果相同
GET .../executing/<id>/<slug>/4   state=PLANNING                新页，显示当时的状态
```

### system.runtime.optimizer_rule_stats

查本 FE 启动以来每条优化规则的执行次数和耗时，重启后清零。没有执行过的规则也有一行，次数为 0，耗时为 NaN。

`rule_name varchar`、`invocations bigint`、`matches bigint`、`failures bigint`、`average_time double`、`time_distribution_percentiles map(double, double)`。

- `invocations` 是规则真正执行的次数，`matches` 是其中改变了计划的次数。报错的执行只计入 `failures`。
- `average_time` 的单位是微秒，`time_distribution_percentiles` 的值是纳秒，键从 0.0 到 0.99。两个单位与 Trino 相同，比较前先换算。
- 从候选计划中选最优等整体步骤不在表里，见[查询详情](../administration/observations.md#规划时间花在哪里)。

```sql
SELECT rule_name, invocations, matches, average_time
FROM system.runtime.optimizer_rule_stats
WHERE invocations > 0
ORDER BY invocations * average_time DESC
LIMIT 5;
```

## 每个 Catalog 的 information_schema

### information_schema.columns

按 ordinal_position 还原列序，注意下述漏表情形。

`table_catalog varchar`、`table_schema varchar`、`table_name varchar`、`column_name varchar`、`ordinal_position bigint`、`column_default varchar`、`is_nullable varchar`、`data_type varchar`。

### information_schema.schemata

查本 Catalog 的 Schema。

`catalog_name varchar`、`schema_name varchar`。

### information_schema.tables

查表名与对象类型。

`table_catalog varchar`、`table_schema varchar`、`table_name varchar`、`table_type varchar`。

### information_schema.views

查看普通视图定义。

`table_catalog varchar`、`table_schema varchar`、`table_name varchar`、`view_definition varchar`。

## system.jdbc

供驱动按 JDBC 元数据接口发现目录、表、列和类型。部分接口只返回列结构，驱动可据此读取空结果。需要数据库对象清单时优先查对应目录的 information_schema。

### system.jdbc.attributes

`type_cat varchar`、`type_schem varchar`、`type_name varchar`、`attr_name varchar`、`data_type bigint`、`attr_type_name varchar`、`attr_size bigint`、`decimal_digits bigint`、`num_prec_radix bigint`、`nullable bigint`、`remarks varchar`、`attr_def varchar`、`sql_data_type bigint`、`sql_datetime_sub bigint`、`char_octet_length bigint`、`ordinal_position bigint`、`is_nullable varchar`、`scope_catalog varchar`、`scope_schema varchar`、`scope_table varchar`、`source_data_type bigint`。

### system.jdbc.catalogs

`table_cat varchar`。

### system.jdbc.columns

`table_cat varchar`、`table_schem varchar`、`table_name varchar`、`column_name varchar`、`data_type bigint`、`type_name varchar`、`column_size bigint`、`buffer_length bigint`、`decimal_digits bigint`、`num_prec_radix bigint`、`nullable bigint`、`remarks varchar`、`column_def varchar`、`sql_data_type bigint`、`sql_datetime_sub bigint`、`char_octet_length bigint`、`ordinal_position bigint`、`is_nullable varchar`、`scope_catalog varchar`、`scope_schema varchar`、`scope_table varchar`、`source_data_type bigint`、`is_autoincrement varchar`、`is_generatedcolumn varchar`。

### system.jdbc.procedure_columns

`procedure_cat varchar`、`procedure_schem varchar`、`procedure_name varchar`、`column_name varchar`、`column_type bigint`、`data_type bigint`、`type_name varchar`、`precision bigint`、`length bigint`、`scale bigint`、`radix bigint`、`nullable bigint`、`remarks varchar`、`column_def varchar`、`sql_data_type bigint`、`sql_datetime_sub bigint`、`char_octet_length bigint`、`ordinal_position bigint`、`is_nullable varchar`、`specific_name varchar`。

### system.jdbc.procedures

`procedure_cat varchar`、`procedure_schem varchar`、`procedure_name varchar`、`remarks varchar`、`procedure_type bigint`、`specific_name varchar`。

### system.jdbc.pseudo_columns

`table_cat varchar`、`table_schem varchar`、`table_name varchar`、`column_name varchar`、`data_type bigint`、`column_size bigint`、`decimal_digits bigint`、`num_prec_radix bigint`、`column_usage varchar`、`remarks varchar`、`char_octet_length bigint`、`is_nullable bigint`。

### system.jdbc.schemas

`table_schem varchar`、`table_catalog varchar`。

### system.jdbc.super_tables

`table_cat varchar`、`table_schem varchar`、`table_name varchar`、`supertable_name varchar`。

### system.jdbc.super_types

`type_cat varchar`、`type_schem varchar`、`type_name varchar`、`supertype_cat varchar`、`supertype_schem varchar`、`supertype_name varchar`。

### system.jdbc.table_types

`table_type varchar`。

### system.jdbc.tables

`table_cat varchar`、`table_schem varchar`、`table_name varchar`、`table_type varchar`、`remarks varchar`、`type_cat varchar`、`type_schem varchar`、`type_name varchar`、`self_referencing_col_name varchar`、`ref_generation varchar`。

### system.jdbc.types

`type_name varchar`、`data_type bigint`、`precision bigint`、`literal_prefix varchar`、`literal_suffix varchar`、`create_params varchar`、`nullable bigint`、`case_sensitive boolean`、`searchable bigint`、`unsigned_attribute boolean`、`fixed_prec_scale boolean`、`auto_increment boolean`、`local_type_name varchar`、`minimum_scale bigint`、`maximum_scale bigint`、`sql_data_type bigint`、`sql_datetime_sub bigint`、`num_prec_radix bigint`。

### system.jdbc.udts

`type_cat varchar`、`type_schem varchar`、`type_name varchar`、`class_name varchar`、`data_type varchar`、`remarks varchar`、`base_type varchar`。
