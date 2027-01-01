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

# Iceberg 表过程参数与执行检查

[操作与版本](README.md) · [DDL](../../sql-statements/alter-table.md) · [提交结果](lake-publication.md)

使用 `ALTER TABLE lake.demo_shop.sales EXECUTE 过程名(参数名 => 值)`。本页列出可写 REST 表上的入口。Native Glue 基表也支持 `optimize`、`optimize_manifests`、`expire_snapshots` 和 `remove_orphan_files`。后两项各自的请求默认值为 7 天。调整会话中的保留下限只改变检查条件。先确认用户有相应读取、写入和删除权限，目标不属于受保护的物化视图存储。先记录 SHOW CREATE TABLE、当前快照和 `$refs`。没有通用的撤销命令。网络中断后要先[判定提交状态](lake-publication.md)，再决定是否重试。

## 注销 REST 基表

停写并保存当前表身份和元数据位置后，可要求 REST 服务只移除目录条目。

```sql
CALL orders_rest.system.unregister_table('sales', 'events');
```

请求不带 `purgeRequested=true`，客户端不删除文件。服务不允许注销时语句失败。此过程独立于 `iceberg.register-table-procedure.enabled`。需要回收文件时参见 [REST 建表与删除](lifecycle.md#rest-建表与删除)。

## S3 Tables 的限制

以服务返回的最终表位置为准。例如 `s3://orders--table-s3` 是表桶根，普通桶中的同名子目录不触发这些限制。本机文件凭据和目录委派适用相同规则。

写入表桶跳过扩展统计文件，`ANALYZE` 不受支持。需要客户端删除对象的 `expire_snapshots` 和 `remove_orphan_files` 在修改表之前就会被拒绝。请通过服务核实保留策略。REST 的 `DROP TABLE` 仍向目录请求 purge，拒绝时向调用者报错。

## 恢复与扩展统计

以下两个表过程适用于可写的 Iceberg REST 普通表，不接受 WHERE。物化视图及其存储表、原生 Glue 和 HMS 不提供这两个过程。

### `rollback_to_snapshot`

必填 `snapshot_id BIGINT`。可按位置或按名称传入。先按[原表恢复步骤](recovery.md#在原表切换快照)核对历史和当前定义，再用实际快照号替换 302。以下两条语句选择一条。

```sql
ALTER TABLE lake.sales.orders EXECUTE rollback_to_snapshot(302);
```

```sql
CALL lake.system.rollback_to_snapshot('sales', 'orders', 302);
```

表过程检查目标表的过程权限，成功返回 `metric_name`、`metric_value` 两列和零行。兼容 Trino 484 的目录 CALL 按目录过程授权，参数为 `SCHEMA VARCHAR`、`TABLE VARCHAR`、`SNAPSHOT_ID BIGINT`，均不可为 NULL。成功返回 CALL 完成信息，没有行数。授予目录过程权限时请考虑它可切换该目录中的表。

两者只移动 main，目标可以是保留中的另一个根。不会新增数据快照、改写当前列定义、清理其他快照或还原旧表属性。

### `drop_extended_stats`

```sql
ALTER TABLE lake.sales.orders EXECUTE drop_extended_stats;
SHOW STATS FOR lake.sales.orders;
```

解除所有快照的表级扩展统计文件引用。返回一行 `removed_statistics_count`，值为成功事务列出的文件数。原有两份时返回 2，无并发更新时再次执行返回 0。保留分区统计和数据文件自带的上下界等基础统计，不直接删除 Puffin 对象。按需执行 `ANALYZE lake.sales.orders` 重新收集。

请与 ANALYZE 和写入错开。按快照号移除时，同一快照的新统计可能被一起移除。两个并发过程如果都列出同一份文件且均提交成功，可能各报 1，不能把计数相加当作已删除的物理文件数。

## 登记与注销 Iceberg 基表

REST 和原生 Glue 接受 VARCHAR 参数，可全按位置或全按名称传递。先核对 [REST 交接](lifecycle.md#交接-rest-基表)或 [Glue 交接](lifecycle.md#交接-glue-基表)，再按实际名称、表根和最后确认的指针填写。以下两条命令分步执行。注销结果不明时暂停，不能继续登记。

```text
CALL orders_native.system.unregister_table('sales', 'events')
```

在接收目录开启 `iceberg.register-table-procedure.enabled` 后，用接收方身份操作。

```text
CALL destination.system.register_table(
    schema_name => 'sales',
    table_name => 'events',
    table_location => 's3://warehouse/events',
    metadata_file_name => '00007-6db576dc-1111-4444-aaaa-1e04eb82c371.metadata.json',
    metadata_location => 's3://warehouse/events/metadata')
```

例如，源目录确认的完整路径为 `s3://warehouse/events/metadata/00007-6db576dc-1111-4444-aaaa-1e04eb82c371.metadata.json` 时，把最后一个斜杠前的目录和后面的文件名分开传入，如上例所示。两边都使用默认元数据目录，且确认没有未提交的高版本文件时，才考虑让接收方自动发现文件。

```text
CALL destination.system.register_table('sales', 'events', 's3://warehouse/events')
```

- 注销要求执行过程和 DROP TABLE 权限，参数依次是 `schema_name`、`table_name`。只移除目录记录，保留元数据、快照和数据文件。关闭注册不影响注销。
- 注册要求执行过程和建表权限。前三项必填，顺序如上。`table_location` 是元数据正文声明的表根。第 4 项只接受文件名，不能是空白或包含 `/`。第 5 项是目录，默认是表根下的 `metadata`。
- 指定文件名时直接读该文件。省略时从以 `.metadata.json` 结尾的候选中按数字选唯一最高版本，包括 `v7.metadata.json` 或 `00007-<uuid>.gz.metadata.json`。无候选、版本无法解析或最高号并列时报错。若上次提交只发布到第 7 版，目录里还有一次失败尝试留下的第 8 版，自动发现仍可能选中第 8 版。交接时建议显式选择已确认的文件。
- 登记后先核对表 UUID、元数据指针、字段 ID、快照历史和实际业务数据。注册不会写入新元数据或生成快照。

## 整理和登记

### `optimize`

```sql
ALTER TABLE lake.sales.orders_layout EXECUTE optimize(
    file_size_threshold => '100MB', sorted_by => ARRAY['id DESC']
) WHERE region = 'east';
```

在[示例表](table-properties.md#数据文件的写出布局)中，region 是原值分区列。仅有一个小文件且没有删除记录时，过程不会为了换序而重写它。可用字面量比较、IN、BETWEEN、IS NULL 和 AND 筛选完整分区，也可按 `"$partition"`、`"$path"` 或 `"$file_modified_time"` 筛选。修改时间使用带时区的时间戳，例如 `TIMESTAMP '2026-01-01 00:00:00 UTC'`。仍需逐行计算或无法完整执行的条件会被拒绝。

`file_size_threshold` 是大小文本，省略时为 `'100MB'`。`sorted_by` 省略时沿用表顺序，空数组关闭本次排序。文件大小影响选择，挂有删除记录的文件即便超过阈值也可能被改写。选中原文件后规划与提交之间若出现分区规范变化，重读定义后再发起。返回重写数据文件、移除删除文件、新增数据文件的三个计数。核对行集、活跃文件和行血缘，原文件是否还可读取决于快照保留。参阅[两次追加练习](snapshot-audit.md)。

### `optimize_manifests`

没有参数。整理清单布局，数据文件内容保持原样。没有可合并清单时可无行返回。实际改写时读四项指标，分别是改写、新增、保留的 manifest 数以及处理的条目数。对照 `$manifests` 和基表行集，重新提交前先核对上一次提交的快照。

### `add_files`

必填 `location` 和 `format => 'PARQUET'`。`recursive_directory` 是文本，默认 `'fail'`，发现可见子目录文件即失败，`'true'` 递归纳入，`'false'` 跳过子目录。需启用过程，目标为非分区 V1 或 V2 的 main。按[文件登记条件](dml.md#登记已有-parquet-文件)核对字段 ID 或名称映射、路径、权限和当前快照中的存活记录。表缺少映射时，成功的登记会同时安装映射，即使追加的文件数为零。

登记把现有文件纳入表管理，调用前确认生产方已封存文件，且不与其他表共用清理路径。对照 `$files` 和数据行，失败后查每条候选路径再决定是否重新登记。不要直接删除已登记的对象。

## 快照和物理清理

### `expire_snapshots`

`retention_threshold` 默认 `'7d'`，须满足目录的有效下限。`retain_last` 至少为 1，省略则使用表属性 `history.expire.min-snapshots-to-keep`，通常为 1。`clean_expired_metadata` 默认 false，为 true 时还可能清除无用的旧 Schema 和分区规范。`gc.enabled=false` 时拒绝。

先对照各分支和标签的保留设置。过期提交会改变可读历史，随后才回收文件，成功无结果行。查 `$snapshots`、`$refs` 和回收日志。已经删除的文件只有在另有完整副本和对应元数据时才具备恢复前提。

### `remove_orphan_files`

唯一参数 `retention_threshold` 默认 `'7d'`，此过程有独立的最小保留期。按[完整扫描规则](maintenance.md)核对目录所有权、活跃引用、对象时间和仍在写入的文件。共享目录、未完成的长写入或无法核对的发布结果都应先排查。该操作可直接删除未被引用的物理对象。逐项检查处理的 manifest、活跃和扫描文件数、删除数及字节数。误删未提交文件不能靠时间旅行恢复。

## 定义和列序

| 过程 | 必填项和缺省 | 操作后的检查与恢复条件 |
|---|---|---|
| `move_column` | `column`、`position`，位置为 FIRST 时不需要参照列，BEFORE 或 AFTER 需 `reference` | 对照 SHOW COLUMNS 和旧列序。按位置写入前重新核对目标列。恢复要知道原相邻列 |
| `set_column_not_null` | `column`，可指定受支持的嵌套字段路径 | 对历史数据先查 NULL 并确保后续写入符合约束。核对定义，解除用 ALTER COLUMN DROP NOT NULL，已拒绝的写入需单独处理 |
| `unset_extra_properties` | `keys` 为键名数组，`if_exists` 默认 false，缺键时失败 | 先保存原键值，重新读取属性确认逐项移除。需要恢复时只能重新设置可写的属性 |

例子及受保护的键见[模式演进](schema-evolution.md)。调整列和属性不保证既有文件被重写，建议选一份旧文件和一次新写入分别验证。

## 快照名称

### `create_tag`

`name` 必填。`snapshot_id` 省略时选当前快照。`replace` 和 `if_not_exists` 默认都为 false，选择替换或跳过之一。先记下同名标签原先的快照号，修改后在 `$refs` 核对类型、目标和按标签读取的行集。跳过同名对象不代表它已指向预期快照。

### `drop_tag`

`name` 必填，`if_exists` 默认 false。删除的是标签，后续过期可能使原快照不可读。确认分支、消费任务和保留要求。只有原快照尚在时才可按记下的 ID [重建标签](branches-and-tags.md)。

## 仅开发构建

`add_equality_delete` 使用 `columns` 字段名数组与 `rows` 行数组构造等值删除文件，两项都需要。值的数量和类型应与字段顺序匹配。该入口服务于隔离测试，改变可见行集。用 V2 独占表核对命中行、其余行及历史快照。正常应用按 [DELETE](../../sql-statements/delete.md) 的语义变更数据。

[从五笔订单核对维护结果](maintenance.md#用五笔订单核对一次维护)，区分无候选、保留期拒绝与真实删除。
