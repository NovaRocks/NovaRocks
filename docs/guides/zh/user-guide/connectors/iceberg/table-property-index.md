# Iceberg 普通表属性索引

[设置与核对](table-properties.md) · [Iceberg](README.md)

由 `tools/ci/docs-reference.sh write` 按普通表声明和拒绝名单生成。NULL 表示没有固定的属性值。受限名称不能用于普通表，不从物化视图或过程推断支持。

| SQL 名称 | 普通表 | 类型 | 声明默认值 |
|---|---|---|---|
| [`data_location`](table-properties.md#data_location) | 公开 | `VARCHAR` | `NULL` |
| [`delete_after_commit_enabled`](table-properties.md#delete_after_commit_enabled) | 公开 | `BOOLEAN` | `NULL` |
| [`format`](table-properties.md#format) | 公开 | `VARCHAR` | `'PARQUET'` |
| [`format_version`](table-properties.md#format_version) | 公开 | `INTEGER` | `2` |
| [`gc_enabled`](table-properties.md#gc_enabled) | 公开 | `BOOLEAN` | `NULL` |
| [`location`](table-properties.md#location) | 公开 | `VARCHAR` | `NULL` |
| [`maintenance_enabled`](table-properties.md#maintenance_enabled) | 公开 | `BOOLEAN` | `NULL` |
| [`max_commit_retry`](table-properties.md#max_commit_retry) | 公开 | `INTEGER` | `NULL` |
| [`max_previous_versions`](table-properties.md#max_previous_versions) | 公开 | `INTEGER` | `NULL` |
| [`parquet_writer_row_group_size`](table-properties.md#parquet_writer_row_group_size) | 公开 | `VARCHAR` | `NULL` |
| [`partitioning`](table-properties.md#partitioning) | 公开 | `ARRAY(VARCHAR)` | `ARRAY[]` |
| [`statistics_collect_on_write`](table-properties.md#statistics_collect_on_write) | 公开 | `BOOLEAN` | `NULL` |
| [`target_max_file_size`](table-properties.md#target_max_file_size) | 公开 | `VARCHAR` | `NULL` |
| [`sorted_by`](table-properties.md#sorted_by) | 受限 | — | — |
| [`compression_codec`](table-properties.md#compression_codec) | 受限 | — | — |
| [`orc_bloom_filter_columns`](table-properties.md#orc_bloom_filter_columns) | 受限 | — | — |
| [`orc_bloom_filter_fpp`](table-properties.md#orc_bloom_filter_fpp) | 受限 | — | — |
| [`parquet_bloom_filter_columns`](table-properties.md#parquet_bloom_filter_columns) | 受限 | — | — |
| [`object_store_layout_enabled`](table-properties.md#object_store_layout_enabled) | 受限 | — | — |
