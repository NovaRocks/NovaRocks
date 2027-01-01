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

# Iceberg 普通表属性

[按名称查属性和默认值](table-property-index.md) · [Iceberg](README.md) · [语句参考](../../sql-statements/create-table.md)

想让新文件变小，先查目标表的 `target_max_file_size`，再看 Catalog。想限制一个 Parquet 行组，则查 `parquet_writer_row_group_size`。这两个值都不会改变已经写完的文件。

## 从声明到结果

这里讨论可写 REST Catalog 下的普通表。`CREATE TABLE` 和 `CREATE TABLE … AS SELECT`（CTAS）用 `WITH (…)`，已有表用 `ALTER TABLE … SET PROPERTIES`。下文说“可改”即允许该 ALTER 入口。CTAS 的属性作用于新表，包括创建时的数据写入。CTAS 不自动继承查询来源的表属性。显式建表可以从同一目录中的一个来源用 [LIKE INCLUDING PROPERTIES](../../sql-statements/create-table.md#选择定义方式) 复制属性。

- **省略。** 新表采用声明默认值或由 Catalog 分配。ALTER 没提到的属性保持不变。
- **DEFAULT。** 请求恢复声明默认。对下文缺省为 NULL 的可改原始键，恢复时删除表级覆盖。不能用 `= NULL` 代替，显式 NULL 是一次赋值。
- **核对。** `SHOW CREATE TABLE` 展示可表达的定义。经授权的管理员可对照原表 UUID、REST LoadTable 的 `metadata.properties`、`format-version`、`location` 和当前分区规范。要证明效果，另查新产生的文件、快照或统计。

## 版本、布局和目录

### `format`

<!-- doc:table 公开 -->

VARCHAR。CREATE 和 CTAS 默认 `'PARQUET'`，只支持 Parquet，名称不区分大小写。可改，DEFAULT 恢复 PARQUET。对应 `write.format.default`。指定 ORC 会被拒绝，设置格式不会转换历史文件。

### `format_version`

<!-- doc:table 公开 -->

INTEGER，CREATE 和 CTAS 默认为 2，可选 1、2、3。它决定[读写能力](format-versions.md)，保存在表元数据的格式版本字段中。已有表先核实所有读写方，再按[版本升级](format-versions.md#版本升级)核对 V2 升 V3。不要将 `format-version` 当作可写的扩展属性。在 V2 上设为 3 后，DEFAULT 指向 2，会因降级被拒绝。恢复旧数据快照也不会降级格式版本。

### `partitioning`

<!-- doc:table 公开 -->

ARRAY(VARCHAR)。新建两种表均默认空数组，即不分区。按[变换规则](partitioning.md)填写完整列表，例如 `ARRAY['region','day(ts)']`。ALTER 替换当前定义，DEFAULT 恢复空列表。按文件的 `spec_id` 区分历史布局，旧文件不会随 ALTER 自动重排。

### `location`

<!-- doc:table 公开 -->

VARCHAR，表根 URI。CREATE 与 CTAS 默认无指定值，优先使用 namespace 目录下带唯一标识的新位置，缺少该目录时由 Catalog 分配。显式指定前确认目录独占、为空、两种角色均可访问。使用 LIKE 继承属性时要核对位置。新表可显式覆盖为独立空目录。替换已有表时沿用原位置，显式指定其他位置会失败。已有表不允许 SET 或重置位置。需要迁移时先验证新表，再切换读写方，参见[建表位置](dml.md)。

### `data_location`

<!-- doc:table 公开 -->

VARCHAR，对应 `write.data.path`。新表与 CTAS 默认不覆盖，写入方在表根下使用 `data`。可改，DEFAULT 撤销覆盖。使用有权读写、可由该表独占管理的存储 URI。改变或重置只影响后续选址，不搬迁旧文件。改变前检查外部清理任务，避免它们删除仍被快照引用的对象。

## 写入与提交

### `target_max_file_size`

<!-- doc:table 公开 -->

VARCHAR，带单位的目标文件大小，例如 `'64MB'`。CREATE、CTAS 默认不设表级值，可改。写入时先取 `write.target-file-size-bytes`，DEFAULT 移除它，重新使用 Catalog 的 `iceberg.target-max-file-size`（缺省 1 GiB）。请给正值。`'0B'` 在本版可建表，首次写入却因原始值不为正返回 `GENERIC_INTERNAL_ERROR`。先恢复 DEFAULT 并核对已发生的效果。目标用于决定何时另开文件，压缩、分区和批次边界使实际文件有大有小。

### `parquet_writer_row_group_size`

<!-- doc:table 公开 -->

VARCHAR，带单位的行组大小。CREATE、CTAS 默认不覆盖，可改。`write.parquet.row-group-size-bytes` 要求大于 0、不超过 2 GiB 且能用平台的 usize 表示。DEFAULT 移除表级值，普通写入采用 128 MiB。一个文件可有多个行组，`$files` 的行数统计不能证明内部行组大小。需按实际文件查看 Parquet 页脚。

两项都按数据量解析，`'1MB'` 归一为 1,048,576 字节。不要把演练用的极小值复制到实际作业。

### `max_commit_retry`

<!-- doc:table 公开 -->

INTEGER，非负，单位为首次尝试之后的次数。新表未显式指定时取 `iceberg.max-commit-retry`，目录未配置时不写入 `commit.retry.num-retries`。可改，0 表示不追加重试，DEFAULT 写入当前目录的配置值，目录未配置时拒绝重置。没有原始键时，[提交方](lake-publication.md#冲突与重新准备)对允许重试的冲突使用 4 次预算，期限或依赖检查可能更早结束。客户端收到未知结果时仍须停止重提，建表发布也不因此自动重复。

写入时收集哪些统计由[目录和会话设置](../../configuration/session-usage.md#collect_extended_statistics_on_write)决定。`SHOW CREATE TABLE` 只显示表本身的属性。

## 维护与保留

### `delete_after_commit_enabled`

<!-- doc:table 公开 -->

BOOLEAN，对应 `write.metadata.delete-after-commit.enabled`。新表未显式指定时取 `iceberg.delete-after-commit-enabled`。两处均省略时不写入该键。此项控制提交后的旧元数据清理，独立于删表时的数据文件处理。

### `max_previous_versions`

<!-- doc:table 公开 -->

INTEGER，至少 1，对应 `write.metadata.previous-versions-max`。新表未显式指定时取 `iceberg.max-previous-versions`。两处均省略时不写入该键。它决定历史元数据文件保留数量，与数据快照保留数量不同。

例如使用 `ALTER TABLE lake.sales.orders SET PROPERTIES max_previous_versions = 2, delete_after_commit_enabled = true`。历史积累足够时，`"orders$metadata_log_entries"` 中可见两版历史加当前一版。REST 服务决定实际清理行为。核实物理删除时，另查对象存储中退出日志的具体路径。日志缩短不能证明文件已删除，保留旧 JSON 也不能替代快照保留。

Native Glue 每次发布新元数据都会滚动历史，包括没有新增快照的 ALTER。只有 `delete_after_commit_enabled=true` 且已确认发布，才尝试删除本次从日志退出的文件。之后打开开关不会追删更早遗留的文件。两个保留属性使用 DEFAULT 时都需要相应的目录配置。

### `gc_enabled`

<!-- doc:table 公开 -->

BOOLEAN，CREATE 与 CTAS 默认没有原始键。可改，DEFAULT 删除 `gc.enabled`，快照清理逻辑缺省按 true 判断。false 会阻止快照过期，但不会阻止 `remove_orphan_files` 扫描删除。设为 true 不会自行调度清理，也不表示目录已独占。先读[维护前检查](maintenance.md)和[删除 Glue 基表](lifecycle.md#删除-glue-基表)。

### `maintenance_enabled`

<!-- doc:table 公开 -->

BOOLEAN，CREATE 和 CTAS 缺省不写 `novarocks.maintenance.enabled`，可改，DEFAULT 移除。存储策略检查能识别显式 false。普通表设为 false 后仍能调用 optimize，不能把它当作禁止用户手工维护的权限开关。允许维护也不保证有定时任务。

## 逐步验证

在已选择的独占可写 Schema 分段操作。确认没有同名表，持有创建、修改、读取、写入和删除权限。记录初始位置。出现预期外的提交错误时，先按[核对步骤](lake-publication.md#不确定提交)处理。

```sql
CREATE TABLE sales (id BIGINT);
SHOW CREATE TABLE sales;
ALTER TABLE sales SET PROPERTIES format='PARQUET', max_commit_retry=0, gc_enabled=false,
    maintenance_enabled=false,
    target_max_file_size='1024B', parquet_writer_row_group_size='512B';
SHOW CREATE TABLE sales;
INSERT INTO sales SELECT x FROM TABLE(sequence(1,20000)) t(x);
SELECT count(*), sum(record_count) FROM "sales$files" WHERE content=0;
SELECT count(*),sum(id) FROM sales;
ALTER TABLE sales SET PROPERTIES format=DEFAULT, gc_enabled=DEFAULT,
    maintenance_enabled=DEFAULT,
    target_max_file_size=DEFAULT, parquet_writer_row_group_size=DEFAULT;
SHOW CREATE TABLE sales;
SELECT count(*), sum(record_count) FROM "sales$files" WHERE content=0;
```

第一次看到 V2 和 PARQUET。第二次能看到 0 次重试和两个字节值。INSERT 用表函数[生成整数行](../../functions/table.md#sequence-表函数)，写入 20,000 行，数据文件多于一个，记录数之和 20,000，表内 id 合计 200,010,000。恢复 DEFAULT 后显式覆盖消失，数据文件数和记录数保持不变。文件个数不作固定预期。

### 新表与版本

```sql
CREATE TABLE sales_copy WITH (format='PARQUET', format_version=3, partitioning=ARRAY['id'],
    gc_enabled=false, maintenance_enabled=false, max_commit_retry=2,
    parquet_writer_row_group_size='1MB', target_max_file_size='8MB') AS SELECT BIGINT '1' id;
SHOW CREATE TABLE sales_copy;
ALTER TABLE sales SET PROPERTIES format_version=3;
ALTER TABLE sales SET PROPERTIES partitioning=ARRAY['id'];
ALTER TABLE sales SET PROPERTIES partitioning=DEFAULT;
SHOW CREATE TABLE sales;
```

CTAS 返回 1，新表为 V3，按 id 分区。源表经单独升级后恢复为不分区，格式仍为 V3。没有向按 id 分区的源表追加两万行。

### 分别执行这些反例

```sql
ALTER TABLE sales SET PROPERTIES format_version=DEFAULT;
ALTER TABLE sales SET PROPERTIES location=DEFAULT;
ALTER TABLE sales SET PROPERTIES max_commit_retry=NULL;
ALTER TABLE sales SET PROPERTIES max_commit_retry=-1;
CREATE TABLE t (id BIGINT) WITH (sorted_by=ARRAY['missing_column']);
CREATE TABLE t (id BIGINT) WITH (made_up=true);
SHOW TABLES LIKE 't';
```

依次为禁止降级（`INVALID_TABLE_PROPERTY`）、位置不可修改（`NOT_SUPPORTED`）、两次非法属性值（`INVALID_TABLE_PROPERTY`）、排序列不存在、未知名（`INVALID_TABLE_PROPERTY`）。最后没有 t。确认只创建了自己的两张表后，执行 `DROP TABLE sales_copy` 和 `DROP TABLE sales`。

## 数据文件的写出布局

以下四个 Parquet 写出属性可用于普通表的 CREATE、CTAS 和 ALTER，只影响后续写出的文件。物化视图的[存储属性](materialized-views.md)、[过程参数](procedures.md)有各自的适用范围。隐藏入口 `extra_properties` 接受原始键值，见[扩展属性](schema-evolution.md#扩展属性可写的键)。保存一对字符串不能证明引擎会执行对应策略。已有 SQL 属性的设置通常不能再用原始键写，普通表的重试次数、数据位置、元数据历史、对象存储布局、Bloom 过滤器和压缩编码例外。

```sql
CREATE TABLE lake.sales.orders_layout (
    id BIGINT, region VARCHAR, amount DOUBLE
) WITH (
    partitioning = ARRAY['region'],
    sorted_by = ARRAY['amount DESC NULLS LAST', 'id'],
    compression_codec = 'SNAPPY',
    parquet_bloom_filter_columns = ARRAY['id'],
    object_store_layout_enabled = true
);
INSERT INTO lake.sales.orders_layout VALUES (7,'east',120), (8,'east',150), (9,'east',NULL);
SHOW CREATE TABLE lake.sales.orders_layout;
SELECT file_path, sort_order_id, record_count
FROM lake.sales."orders_layout$files" WHERE content = 0;
```

同一文件内，150 排在 120 前面，NULL 在最后。文件数随分布和滚动变化。要验证文件顺序，按物理顺序读取 Parquet 的全部行组。要保证 SQL 返回顺序，查询时仍需使用 ORDER BY。

### `sorted_by`

<!-- doc:table 公开 -->

`ARRAY(VARCHAR)`，默认 `ARRAY[]`。可指定方向和 NULL 位置。升序默认 NULL 在前，降序默认 NULL 在后。嵌套 ROW 使用带引号的完整路径，例如 `ARRAY['"payload.label" DESC NULLS FIRST']`。任一级 ROW 为空时该键也为空。不能以数组元素或映射的键值排序。

`ALTER TABLE lake.sales.orders_layout SET PROPERTIES sorted_by=ARRAY[]` 清除表排序。只想暂时停用时，使用 [`sorted_writing_enabled`](../../configuration/session-usage.md#sorted_writing_enabled)。未排序、仅执行外部排序定义的部分键或临时顺序未登记时，文件的排序 ID 为 0。

### `compression_codec`

<!-- doc:table 公开 -->

`VARCHAR`。可选 NONE、SNAPPY、GZIP 或 ZSTD。NONE 写出未压缩列块。省略时表级编码为空，写者采用目录 `iceberg.compression-codec`，默认 ZSTD。SHOW CREATE 可以省略该属性。LZ4 写入不受支持。核对压缩时检查新文件的列块。

### `parquet_bloom_filter_columns`

<!-- doc:table 公开 -->

`ARRAY(VARCHAR)`，默认 `ARRAY[]`。列类型可为 BIGINT、DOUBLE、INTEGER、REAL、UUID、VARBINARY 或 VARCHAR。设置新列表会完整替换旧列表，空列表关闭过滤器。查看 Parquet 列块中的 Bloom filter 可核对是否生效。

### `object_store_layout_enabled`

<!-- doc:table 公开 -->

`BOOLEAN`，建表时采用目录 `iceberg.object-store-layout.enabled`，默认 false。开启后数据文件路径增加散列前缀，便于分散对象存储请求。切换此设置不搬迁已有对象，读取仍按清单中的路径定位。

## 受限的 ORC 属性

### `orc_bloom_filter_columns`

<!-- doc:table 受限 -->

没有 ORC 列过滤器选择入口，普通表写出使用 Parquet。

### `orc_bloom_filter_fpp`

<!-- doc:table 受限 -->

不能设置 ORC 过滤器的误判率。
