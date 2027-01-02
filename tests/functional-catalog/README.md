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

# SQL 与 System 功能目录

功能 ID 表示一个可独立选择的行为领域，例如 `limit`。在 [catalog.toml](catalog.toml)
中给每个 ID 写一行英文描述。相邻领域容易混淆时，用 `boundary` 说明归属。
只有领域内的行为经常被独立修改，且合并选择带来明显运行成本时，才拆成更细的词条。
点号用于组织 ID。runner 始终按完整 ID 匹配。

SQL 用例在 `suite.toml` 中继承 `[functional].primary`。用
`[case_functions.<stem>]` 覆盖主功能或添加次功能。System 场景用
`Scenario::features()` 声明。每个成员有一个主功能。添加次功能时，成员须有保护
该领域的独立断言。

开发验证用功能 ID 和完整成员 ID 组成选集。两侧原生 `--list-declarations` 提供成员、
自有输入、执行前提和暂停事实。说明改动本身要验证的功能以及共享测试输入的作用范围。
[开发验证声明](../../docs/guides/zh/developer-guide/testing/test-governance.md#功能声明发现与开发入口)

使用下面的命令从同一次准备的两个 runner 刷新本页和 SQL suite 表。加上 `--check`
可检查生成区是否需要更新。

```bash
python3 tools/ci/functional-catalog-map.py --prepared "$OUT/inputs"
```

## 按功能查找成员

<!-- functional-catalog-map:start -->
### `aggregate`

Group formation, aggregate evaluation, and partial-state merging

**SQL primary**

- `sql-case:aggregate/agg_bool_or_grouped`
- `sql-case:aggregate/agg_collection_string_dict_semantics`
- `sql-case:aggregate/agg_count_distinct_multi_column`
- `sql-case:aggregate/agg_count_distinct_single`
- `sql-case:aggregate/agg_count_if_global`
- `sql-case:aggregate/agg_count_if_grouped`
- `sql-case:aggregate/agg_count_if_nullable_composite`
- `sql-case:aggregate/agg_covar_corr`
- `sql-case:aggregate/agg_cube_multicast_pipeline_dop`
- `sql-case:aggregate/agg_empty_input_null_semantics`
- `sql-case:aggregate/agg_empty_set_node_global_aggregate`
- `sql-case:aggregate/agg_group_concat_distinct_all_null_group`
- `sql-case:aggregate/agg_group_concat_distinct_grouped`
- `sql-case:aggregate/agg_group_concat_empty_separator`
- `sql-case:aggregate/agg_group_concat_ordered`
- `sql-case:aggregate/agg_group_concat_ordered_default_separator`
- `sql-case:aggregate/agg_group_sum_count_avg`
- `sql-case:aggregate/agg_grouping_sets_v1`
- `sql-case:aggregate/agg_grouping_sets_v2`
- `sql-case:aggregate/agg_having_threshold`
- `sql-case:aggregate/agg_ip_address`
- `sql-case:aggregate/agg_map_agg_extract`
- `sql-case:aggregate/agg_max_min_by_null_value`
- `sql-case:aggregate/agg_multi_table_row_counts`
- `sql-case:aggregate/agg_ndv_empty_null_contract`
- `sql-case:aggregate/agg_percentile_semantics`
- `sql-case:aggregate/agg_quantity_discount_ranges`
- `sql-case:aggregate/agg_region_distribution`
- `sql-case:aggregate/agg_self_contained_aggregate_checks`
- `sql-case:aggregate/agg_sketch_bitmap_varbinary_semantics`
- `sql-case:aggregate/agg_state_typedesc_contract`
- `sql-case:aggregate/agg_statistic_null_window_semantics`
- `sql-case:aggregate/agg_sum_distinct`
- `sql-case:aggregate/agg_test_agg_set_prefetch`
- `sql-case:aggregate/agg_test_agg_split_two_phase`
- `sql-case:aggregate/agg_test_agg_with_limit`
- `sql-case:aggregate/agg_test_agg_with_limit_seq`
- `sql-case:aggregate/agg_test_always_null_statistic_funcs`
- `sql-case:aggregate/agg_test_approx_top_k`
- `sql-case:aggregate/agg_test_approx_top_k_with_null`
- `sql-case:aggregate/agg_test_array_agg`
- `sql-case:aggregate/agg_test_avg_over_flow`
- `sql-case:aggregate/agg_test_bitmap_agg`
- `sql-case:aggregate/agg_test_bool_or`
- `sql-case:aggregate/agg_test_bucket_agg`
- `sql-case:aggregate/agg_test_count_distinct`
- `sql-case:aggregate/agg_test_count_if`
- `sql-case:aggregate/agg_test_distinct_agg`
- `sql-case:aggregate/agg_test_eliminate_agg`
- `sql-case:aggregate/agg_test_empty_input`
- `sql-case:aggregate/agg_test_groupby_array`
- `sql-case:aggregate/agg_test_grouping_set`
- `sql-case:aggregate/agg_test_hll`
- `sql-case:aggregate/agg_test_map_agg`
- `sql-case:aggregate/agg_test_max_min_by_not_filter_nulls_with_nulls`
- `sql-case:aggregate/agg_test_max_min_by_not_filter_nulls_without_nulls`
- `sql-case:aggregate/agg_test_meta_scan_agg`
- `sql-case:aggregate/agg_test_meta_scan_with_renamed_column`
- `sql-case:aggregate/agg_test_min_max_n`
- `sql-case:aggregate/agg_test_ndv_with_varbinary_type`
- `sql-case:aggregate/agg_test_orderby_agg`
- `sql-case:aggregate/agg_test_percentile_approx`
- `sql-case:aggregate/agg_test_percentile_approx_weighted`
- `sql-case:aggregate/agg_test_serialize_key_agg`
- `sql-case:aggregate/agg_test_statistic`
- `sql-case:aggregate/agg_test_streaming_agg`
- `sql-case:aggregate/agg_test_tinyint_agg`
- `sql-case:aggregate/agg_topk_extrema_misc_semantics`
- `sql-case:aggregate/agg_variance_stddev`
- `sql-case:aggregate/aggregate_filter_calls`
- `sql-case:aggregate/aggregate_filter_two_phase`
- `sql-case:aggregate/array_agg_json_semantic_schema`
- `sql-case:aggregate/avg_distinct_partition_union`
- `sql-case:aggregate/b7a_map_grouping_identity`
- `sql-case:aggregate/compressed_key`
- `sql-case:aggregate/compressed_key2`
- `sql-case:aggregate/distinct_aggregate_identity`
- `sql-case:aggregate/distinct_expression_grouping`
- `sql-case:aggregate/distinct_group_by_multi_phase`
- `sql-case:aggregate/f7_json_exact_distinct`
- `sql-case:aggregate/f7_json_grouping_identity`
- `sql-case:aggregate/group_by_auto`
- `sql-case:aggregate/group_concat_persisted_semantics`
- `sql-case:aggregate/grouping_sets_original_aggregate_input`
- `sql-case:aggregate/ordered_aggregate_topn`
- `sql-case:aggregate/pattern_aggregation`
- `sql-case:aggregate/pivot`
- `sql-case:aggregate/pushdown_topn_to_preagg_result`
- `sql-case:aggregate/scalar_integer_mutation_domain`
- `sql-case:aggregate/scalar_integer_persistent_domain`
- `sql-case:aggregate/temporal_extrema`
- `sql-case:aggregate/trino_approx_distinct`
- `sql-case:aggregate/trino_exact_aggregates`
- `sql-case:aggregate/trino_listagg`
- `sql-case:aggregate/weighted_percentile_cdf_controls`
- `sql-case:complex-type/complex_any_value`
- `sql-case:complex-type/complex_group_by`
- `sql-case:function/map_aggregate_input_schema`

**System primary**

- `system-scenario:query-output/ordered-aggregate-depth64` · [definition](../system-test-runner/src/scenarios/query_output.rs)

### `catalog.lifecycle`

Catalog attachment, role-local installation, versions, and restart

**System primary**

- `system-scenario:catalog-state/dev-memory-restart` · [definition](../system-test-runner/src/scenarios/catalog_state.rs)
- `system-scenario:connector/catalog-fe-restart-cache` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:connector/catalog-read-write-runtime` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:connector/catalog-ready-lifecycle` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:connector/catalog-version-drain` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:connector/hive-cache-flush` · [definition](../system-test-runner/src/scenarios/hive_cache_flush.rs)
- `system-scenario:connector/hive-hms-cache` · [definition](../system-test-runner/src/scenarios/hive_hms_cache.rs)

**System secondary**

- `system-scenario:coordinator-lifecycle/static-file-disposable-carrier` · [definition](../system-test-runner/src/scenarios/coordinator_lifecycle.rs)

### `catalog.listing`

Catalog and schema enumeration, metadata visibility, and inspection

**SQL primary**

- `sql-case:hive/hive_metadata_columns`
- `sql-case:iceberg-ddl/trc7_jdbc_metadata`
- `sql-case:iceberg-ddl/trc7_jdbc_predicate_order`
- `sql-case:iceberg-ddl/trino_information_schema_views`
- `sql-case:materialized-view/mv_inventory_cross_namespace`
- `sql-case:materialized-view/mv_show_create`
- `sql-case:materialized-view/mv_show_metadata_shape`
- `sql-case:materialized-view/system_materialized_views`
- `sql-case:optimizer/optimizer_rule_stats_dist`
- `sql-case:sql-reject/iceberg_object_lookup`
- `sql-case:sql-reject/metadata_admission`
- `sql-case:sql-reject/system_catalog_contract`

**System primary**

- `system-scenario:auth-g2/metadata` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g5/objects` · [definition](../system-test-runner/src/scenarios/auth_g5/objects.rs)
- `system-scenario:catalog/opendal-listing-boundary` · [definition](../system-test-runner/src/scenarios/listing.rs)
- `system-scenario:catalog/real-rest-listing` · [definition](../system-test-runner/src/scenarios/listing_real_rest.rs)
- `system-scenario:catalog/sdk-listing` · [definition](../system-test-runner/src/scenarios/listing.rs)
- `system-scenario:catalog/sdk-listing-cancellation` · [definition](../system-test-runner/src/scenarios/listing.rs)
- `system-scenario:connector/hive-catalog-discovery` · [definition](../system-test-runner/src/scenarios/hive_catalog_discovery.rs)
- `system-scenario:connector/hive-hidden-access` · [definition](../system-test-runner/src/scenarios/hive_hidden_access.rs)
- `system-scenario:connector/hive-read-authorization` · [definition](../system-test-runner/src/scenarios/hive_read_authorization.rs)
- `system-scenario:connector/hive-show-create` · [definition](../system-test-runner/src/scenarios/hive_show_create.rs)

**System secondary**

- `system-scenario:auth-g3/view-access` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-metadata` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:connector/rest-table-handoff` · [definition](../system-test-runner/src/scenarios/rest_handoff.rs)
- `system-scenario:membership/duplicate-coordinator-installation` · [definition](../system-test-runner/src/scenarios/worker_membership/node_names.rs)
- `system-scenario:membership/duplicate-worker-installations` · [definition](../system-test-runner/src/scenarios/worker_membership/node_names.rs)
- `system-scenario:oauth/rest-user-sessions` · [definition](../system-test-runner/src/scenarios/oauth/rest_user_sessions.rs)

### `catalog.placement`

Task placement against installed or advertised catalog definitions

**System primary**

- `system-scenario:connector/static-catalog-placement` · [definition](../system-test-runner/src/scenarios/static_catalog_placement.rs)
- `system-scenario:coordinator-lifecycle/catalog-partial-readiness` · [definition](../system-test-runner/src/scenarios/coordinator_lifecycle.rs)
- `system-scenario:membership/catalog-manifest-pages` · [definition](../system-test-runner/src/scenarios/catalog_manifest_pages.rs)

**System secondary**

- `system-scenario:auth-g2/rule-lifecycle` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:membership/discovery-iceberg` · [definition](../system-test-runner/src/scenarios/worker_membership.rs)
- `system-scenario:scan/iceberg-cache-catalog-eligibility` · [definition](../system-test-runner/src/scenarios/connector.rs)

### `catalog.planning`

Connector metadata planning, admission, and scan preparation

**SQL primary**

- `sql-case:hive/hive_flat_orders`
- `sql-case:hive/hive_partition_projection`
- `sql-case:hive/hive_selected_partitions`

**System primary**

- `system-scenario:catalog-planning/direct-and-proxied-connector-rows` · [definition](../system-test-runner/src/scenarios/catalog_planning.rs)
- `system-scenario:catalog-planning/independent-progress-during-held-read` · [definition](../system-test-runner/src/scenarios/catalog_planning.rs)
- `system-scenario:catalog-planning/worker-memory-refusal-and-recovery` · [definition](../system-test-runner/src/scenarios/catalog_planning.rs)
- `system-scenario:catalog/connector-read-queued-progress` · [definition](../system-test-runner/src/scenarios/catalog_planning.rs)
- `system-scenario:connector/hive-parquet-scan` · [definition](../system-test-runner/src/scenarios/hive_parquet_scan.rs)
- `system-scenario:connector/hive-partition-access` · [definition](../system-test-runner/src/scenarios/hive_partition_access.rs)
- `system-scenario:connector/hive-partition-projection` · [definition](../system-test-runner/src/scenarios/hive_partition_projection.rs)
- `system-scenario:connector/hive-redirection` · [definition](../system-test-runner/src/scenarios/hive_redirection.rs)

**System secondary**

- `system-scenario:connector/hive-file-discovery` · [definition](../system-test-runner/src/scenarios/hive_file_discovery.rs)
- `system-scenario:connector/hive-hidden-access` · [definition](../system-test-runner/src/scenarios/hive_hidden_access.rs)
- `system-scenario:connector/hive-hms-cache` · [definition](../system-test-runner/src/scenarios/hive_hms_cache.rs)
- `system-scenario:connector/hive-nested-projection` · [definition](../system-test-runner/src/scenarios/hive_nested_projection.rs)
- `system-scenario:connector/hive-parquet-pruning` · [definition](../system-test-runner/src/scenarios/hive_parquet_pruning.rs)
- `system-scenario:connector/hive-partition-requests` · [definition](../system-test-runner/src/scenarios/hive_partition_requests.rs)
- `system-scenario:connector/hive-temporal-files` · [definition](../system-test-runner/src/scenarios/hive_temporal_files.rs)
- `system-scenario:iceberg/multi-file-range-reads` · [definition](../system-test-runner/src/scenarios/iceberg_range_reads.rs)

### `catalog.publication`

Catalog commit outcomes, preparation replay, and visibility

**System primary**

- `system-scenario:catalog-publication/expiry-concurrency` · [definition](../system-test-runner/src/scenarios/catalog_publication.rs)
- `system-scenario:catalog-publication/late-commit-observation` · [definition](../system-test-runner/src/scenarios/catalog_publication.rs)
- `system-scenario:catalog-publication/manifest-reprepare` · [definition](../system-test-runner/src/scenarios/catalog_publication.rs)
- `system-scenario:catalog-publication/stream-deadline` · [definition](../system-test-runner/src/scenarios/catalog_publication.rs)
- `system-scenario:connector/vended-credential-create-database-post-publish-404` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:connector/vended-credential-write-outcome` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:connector/vended-credential-write-outcome-post-publish-400` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:connector/vended-credential-write-outcome-post-publish-404` · [definition](../system-test-runner/src/scenarios/connector.rs)

**System secondary**

- `system-scenario:catalog-publication/atomic-replacement` · [definition](../system-test-runner/src/scenarios/catalog_publication.rs)

### `catalog.view`

View definition, replacement, resolution, and removal

**SQL primary**

- `sql-case:iceberg-ddl/drop_database_force_needs_view_enumeration`
- `sql-case:iceberg-ddl/trino_definition_column_names`
- `sql-case:iceberg-ddl/trino_view_schema_contract`
- `sql-case:iceberg-rest/iceberg_rest_view_materialized_view_guard`
- `sql-case:iceberg-rest/iceberg_rest_view_replace`
- `sql-case:sort/canonical_view_retention`

**System primary**

- `system-scenario:auth-g3/view-access` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g3/view-commands` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-context` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g5/views-mv` · [definition](../system-test-runner/src/scenarios/auth_g5/views_mv.rs)

**System secondary**

- `system-scenario:auth-10/ldap-group-access` · [definition](../system-test-runner/src/scenarios/auth_sources.rs)
- `system-scenario:auth-g2/metadata` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g3/mv-read` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g3/view-functions` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:oauth/rest-user-sessions` · [definition](../system-test-runner/src/scenarios/oauth/rest_user_sessions.rs)
- `system-scenario:oauth/table-storage-credentials` · [definition](../system-test-runner/src/scenarios/oauth/table_storage.rs)

### `collection.array`

Array construction, indexing, ordering, coercion, and value comparison

**SQL primary**

- `sql-case:complex-type/array_common_coercion`
- `sql-case:complex-type/array_comparison_null_contract`
- `sql-case:complex-type/array_generate_temporal_domain`
- `sql-case:complex-type/array_null_elements`
- `sql-case:complex-type/array_ordered_logical_null`
- `sql-case:complex-type/array_sortby_null_order_controls`
- `sql-case:complex-type/array_varchar_common_coercion`
- `sql-case:complex-type/complex_array_basic_functions`
- `sql-case:complex-type/complex_array_slice_concat_distinct`
- `sql-case:complex-type/complex_array_slice_zero_offset_semantics`
- `sql-case:complex-type/complex_array_sort_join`
- `sql-case:complex-type/complex_test_array`
- `sql-case:complex-type/complex_test_array_contains`
- `sql-case:complex-type/complex_test_array_distinct`
- `sql-case:complex-type/complex_test_array_intersect`
- `sql-case:complex-type/complex_test_array_min_max`
- `sql-case:complex-type/complex_test_array_remove`
- `sql-case:complex-type/complex_test_array_sortby`
- `sql-case:complex-type/complex_test_arrays_overlap`
- `sql-case:complex-type/complex_test_arrays_zip`
- `sql-case:complex-type/single_expression_depth63_map`
- `sql-case:function/concat_array_family`

**System secondary**

- `system-scenario:connector/hive-nested-projection` · [definition](../system-test-runner/src/scenarios/hive_nested_projection.rs)

### `collection.lambda`

Lambda binding and evaluation in higher-order collection functions

**SQL primary**

- `sql-case:complex-type/b7c_collection_lambda_contract`
- `sql-case:complex-type/complex_map_higher_order`
- `sql-case:complex-type/complex_test_array_filter`
- `sql-case:complex-type/complex_test_array_map`
- `sql-case:complex-type/complex_test_array_map_2`
- `sql-case:complex-type/complex_test_array_sort_lambda`

### `collection.map`

Map construction, lookup, key identity, and entry manipulation

**SQL primary**

- `sql-case:complex-type/b7a_map_ordered_null`
- `sql-case:complex-type/complex_map_basic_functions`
- `sql-case:complex-type/complex_map_concat_override`
- `sql-case:complex-type/complex_map_empty_concat_entries`
- `sql-case:complex-type/complex_map_entries_semantics`
- `sql-case:complex-type/complex_map_keys_values_unnest`
- `sql-case:complex-type/complex_map_subscript_access`
- `sql-case:complex-type/map_null_values_lookup`
- `sql-case:function/function_str_to_map`

**System secondary**

- `system-scenario:connector/hive-nested-projection` · [definition](../system-test-runner/src/scenarios/hive_nested_projection.rs)

### `coordinator.lifecycle`

Coordinator start, drain, shutdown, and in-flight control

**System primary**

- `system-scenario:auth-8/gateway-startup` · [definition](../system-test-runner/src/scenarios/auth_g5/gateway_startup.rs)
- `system-scenario:auth-g5/gateway` · [definition](../system-test-runner/src/scenarios/auth_g5/gateway.rs)
- `system-scenario:coordinator-lifecycle/blue-green-session-cutover` · [definition](../system-test-runner/src/scenarios/coordinator_lifecycle.rs)
- `system-scenario:coordinator-lifecycle/crash-during-slow-read` · [definition](../system-test-runner/src/scenarios/query_lifecycle/coordinator_crash.rs)
- `system-scenario:coordinator-lifecycle/crash-with-retained-terminal` · [definition](../system-test-runner/src/scenarios/query_lifecycle/coordinator_crash.rs)
- `system-scenario:coordinator-lifecycle/forced-drain` · [definition](../system-test-runner/src/scenarios/coordinator_lifecycle.rs)
- `system-scenario:coordinator-lifecycle/graceful-drain` · [definition](../system-test-runner/src/scenarios/coordinator_lifecycle.rs)
- `system-scenario:coordinator-lifecycle/management-response-drain` · [definition](../system-test-runner/src/scenarios/coordinator_lifecycle/management_response_drain.rs)
- `system-scenario:oauth/gateway-cutover` · [definition](../system-test-runner/src/scenarios/oauth/gateway_cutover.rs)
- `system-scenario:trino-protocol/drain` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)

**System secondary**

- `system-scenario:oauth/migration-edge-ui` · [definition](../system-test-runner/src/scenarios/oauth/migration_edge_ui.rs)
- `system-scenario:query-concurrency/resource-group-memory` · [definition](../system-test-runner/src/scenarios/query_concurrency/resource_group_memory.rs)

### `cte`

Common table expression binding, sharing, and consumer execution

**SQL primary**

- `sql-case:cte/cte_in_where_subquery`
- `sql-case:cte/cte_multi_alias`
- `sql-case:cte/cte_multicast_branch_withdrawal`
- `sql-case:cte/cte_multicast_consumer_layouts`
- `sql-case:cte/cte_multicast_evaluated_once`
- `sql-case:cte/cte_multicast_retained_self_join`
- `sql-case:cte/cte_recursive`
- `sql-case:cte/cte_unused_reference_dist`

**System primary**

- `system-scenario:task-execution/cte-retained-branch-progress` · [definition](../system-test-runner/src/scenarios/exchange_flow_cte_retained.rs)
- `system-scenario:task-execution/cte-retained-cancel` · [definition](../system-test-runner/src/scenarios/exchange_flow_cte_retained.rs)

### `decimal`

Decimal precision, arithmetic, storage, and overflow behavior

**SQL primary**

- `sql-case:decimal/abs_result_width_contract`
- `sql-case:decimal/decimal_error_policy_contract`
- `sql-case:decimal/decimal_legacy_mul_effect`
- `sql-case:decimal/decimal_overflow_promotion_contract`
- `sql-case:decimal/decimal_type_carrier_boundary`
- `sql-case:decimal/test_decimal256_aggregate_function`
- `sql-case:decimal/test_decimal256_arithmetic_overflow`
- `sql-case:decimal/test_decimal256_cast_operations`
- `sql-case:decimal/test_decimal256_complex_types`
- `sql-case:decimal/test_decimal256_partitioned_tables`
- `sql-case:decimal/test_decimal256_predicate`
- `sql-case:decimal/test_decimal256_string_functions`
- `sql-case:decimal/test_decimal256_subquery_cte`
- `sql-case:decimal/test_decimal256_window_functions`
- `sql-case:decimal/test_decimal_cast`
- `sql-case:decimal/test_decimal_overflow`
- `sql-case:decimal/test_decimal_to_double`
- `sql-case:decimal/test_read_write_decimal256`
- `sql-case:decimal/trino_decimal_operators`

**System secondary**

- `system-scenario:connector/hive-temporal-files` · [definition](../system-test-runner/src/scenarios/hive_temporal_files.rs)

### `dictionary`

Dictionary-encoded values and their retention across operators

**SQL primary**

- `sql-case:low-cardinality/aggregate_fastpath`
- `sql-case:low-cardinality/filter_fastpath`
- `sql-case:low-cardinality/iceberg_dictionary_output_entry`
- `sql-case:low-cardinality/null_roundtrip`
- `sql-case:low-cardinality/observability`
- `sql-case:low-cardinality/ordinary_view_cutover_oracle`
- `sql-case:low-cardinality/runtime_filter_value_domain`

### `distributed-writer`

Writer placement, partition routing, batching, and result delivery

**SQL primary**

- `sql-case:iceberg-dml/writer_large_prepared_set`
- `sql-case:iceberg-dml/writer_open_partition_limit`
- `sql-case:iceberg-rest/pir8_iceberg_write_sink_shape`
- `sql-case:iceberg-rest/writer_hot_partition`
- `sql-case:iceberg-rest/writer_partition_affinity`
- `sql-case:iceberg-rest/writer_target_size`

**System primary**

- `system-scenario:connector/distributed-writer-concurrent-progress` · [definition](../system-test-runner/src/scenarios/distributed_writer.rs)
- `system-scenario:connector/distributed-writer-dataflow` · [definition](../system-test-runner/src/scenarios/distributed_writer.rs)
- `system-scenario:connector/distributed-writer-faults` · [definition](../system-test-runner/src/scenarios/distributed_writer.rs)
- `system-scenario:connector/distributed-writer-row-level` · [definition](../system-test-runner/src/scenarios/distributed_writer.rs)
- `system-scenario:connector/distributed-writer-row-level-small-slots` · [definition](../system-test-runner/src/scenarios/distributed_writer.rs)
- `system-scenario:connector/distributed-writer-wide-fragment` · [definition](../system-test-runner/src/scenarios/distributed_writer.rs)
- `system-scenario:connector/distributed-writer-wide-fragment-refusal` · [definition](../system-test-runner/src/scenarios/distributed_writer.rs)

**System secondary**

- `system-scenario:connector/managed-output-storage-conformance` · [definition](../system-test-runner/src/scenarios/managed_output_storage.rs)

### `exchange.flow`

Exchange flow control, backpressure, and progress

**System primary**

- `system-scenario:exchange/bounded-backpressure` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/control-liveness` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/long-wait-without-idle-failure` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-cancel` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-cancel-held-head` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-consumed` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-keeps-sibling` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-missing-head` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-parent-keeps-sibling` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-query-limit` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-restricted-input` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-unit-replay` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)

**System secondary**

- `system-scenario:execution-failure/pool-drain` · [definition](../system-test-runner/src/scenarios/execution_failure/pool_drain.rs)

### `exchange.gather`

Gather exchange delivery from many senders to one receiver

This entry covers delivery through the gather stage and its use in a distributed query.

**System secondary**

- `system-scenario:connector/iceberg-cold-projection` · [definition](../system-test-runner/src/scenarios/iceberg_progressive_discovery/cold_projection.rs)
- `system-scenario:limit/distributed-stages` · [definition](../system-test-runner/src/scenarios/query_lifecycle/distributed_limit.rs)

### `exchange.layout`

Exchange distribution requirements and payload layout preservation

**SQL primary**

- `sql-case:complex-type/schema_free_exchange_count_only`
- `sql-case:complex-type/schema_free_exchange_depth64_list`
- `sql-case:complex-type/schema_free_exchange_depth64_map`
- `sql-case:complex-type/schema_free_exchange_depth64_map_aggregate`
- `sql-case:complex-type/schema_free_exchange_depth64_struct`
- `sql-case:complex-type/schema_free_exchange_dictionary_values`

### `exchange.lifecycle`

Exchange identity, route replay, and independently closing delivery edges

**System primary**

- `system-scenario:exchange/cross-query-probe-build` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/grant-subscription-rebuild` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/unit-replay` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:task-execution/multicast-normal-close-keeps-sibling` · [definition](../system-test-runner/src/scenarios/exchange_normal_close.rs)
- `system-scenario:task-execution/same-edge-normal-close-keeps-sibling` · [definition](../system-test-runner/src/scenarios/exchange_normal_close.rs)

**System secondary**

- `system-scenario:exchange/merging-cancel` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-cancel-held-head` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-consumed` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-keeps-sibling` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-missing-head` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-parent-keeps-sibling` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-query-limit` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-restricted-input` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-unit-replay` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:query-cancel/unreachable-peer-local-exit` · [definition](../system-test-runner/src/scenarios/query_lifecycle/unreachable_peer.rs)

### `filter`

Predicate evaluation, coercion, and SQL three-valued filtering

**SQL primary**

- `sql-case:complex-type/complex_binary_comparison`
- `sql-case:complex-type/complex_in_predicate`
- `sql-case:filter/between_symmetric`
- `sql-case:filter/filter_basic_comparison`
- `sql-case:filter/filter_binary_pred_child_type_coercion`
- `sql-case:filter/filter_boolean_truth_tests`
- `sql-case:filter/filter_case_when_simplify`
- `sql-case:filter/filter_customer_dates_metrics`
- `sql-case:filter/filter_decimal_binary_pred_mixed_precision`
- `sql-case:filter/filter_flat_in_membership`
- `sql-case:filter/filter_in_between_like`
- `sql-case:filter/filter_is_not_null_and_range`
- `sql-case:filter/filter_mixed_float_int_comparison`
- `sql-case:filter/filter_multiple_subqueries`
- `sql-case:filter/filter_null_or_predicate`
- `sql-case:filter/filter_nullable_three_valued_logic`
- `sql-case:filter/filter_region_group_by_threshold`
- `sql-case:filter/tablesample_bernoulli`
- `sql-case:filter/test_clone_expr`
- `sql-case:filter/test_scan_predicate_expr_reuse`
- `sql-case:filter/wide_predicate_terms`

**System primary**

- `system-scenario:auth-g4/policy-read` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)

**System secondary**

- `system-scenario:auth-g4/policy-errors` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-rewrite` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)

### `hive.hms-interop`

Hive Metastore protocol interoperability across service versions

**System primary**

- `system-scenario:connector/hive-hms-failover` · [definition](../system-test-runner/src/scenarios/hive_hms_failover.rs)
- `system-scenario:connector/hive-hms-protocol` · [definition](../system-test-runner/src/scenarios/hive_hms_protocol.rs)

### `iceberg.ddl`

Iceberg namespace and table definition and property management

**SQL primary**

- `sql-case:iceberg-ddl/alter_column_comment`
- `sql-case:iceberg-ddl/alter_table_comment`
- `sql-case:iceberg-ddl/b7a_iceberg_row_schema`
- `sql-case:iceberg-ddl/catalog_complex_type`
- `sql-case:iceberg-ddl/catalog_time_type`
- `sql-case:iceberg-ddl/create_database`
- `sql-case:iceberg-ddl/create_table_like`
- `sql-case:iceberg-ddl/iceberg_rest_namespace_ddl`
- `sql-case:iceberg-ddl/iceberg_rest_table_ddl`
- `sql-case:iceberg-ddl/pkfk_property`
- `sql-case:iceberg-ddl/table_properties_combined_reject`
- `sql-case:iceberg-ddl/table_properties_raw_keys`
- `sql-case:iceberg-ddl/table_properties_reject_document_prefix`
- `sql-case:iceberg-ddl/table_properties_reject_reserved`
- `sql-case:iceberg-ddl/table_properties_set_unset`
- `sql-case:iceberg-ddl/table_properties_unset_if_exists`
- `sql-case:iceberg-ddl/trc6c_temporal_storage`
- `sql-case:iceberg-ddl/trino_reject_provider_contract`

**System primary**

- `system-scenario:connector/glue-native-handoff` · [definition](../system-test-runner/src/scenarios/glue_native_handoff.rs)
- `system-scenario:connector/glue-native-lifecycle` · [definition](../system-test-runner/src/scenarios/glue_native_lifecycle.rs)

**System secondary**

- `system-scenario:auth-g2/actions` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-read` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:connector/rest-table-handoff` · [definition](../system-test-runner/src/scenarios/rest_handoff.rs)
- `system-scenario:oauth/table-storage-credentials` · [definition](../system-test-runner/src/scenarios/oauth/table_storage.rs)

### `iceberg.defaults`

Iceberg column defaults and their application to existing and new rows

**SQL primary**

- `sql-case:iceberg-ddl/default_boolean`
- `sql-case:iceberg-ddl/default_date`
- `sql-case:iceberg-ddl/default_decimal`
- `sql-case:iceberg-ddl/default_json`
- `sql-case:iceberg-ddl/default_json_strict_validation`
- `sql-case:iceberg-ddl/default_numeric`
- `sql-case:iceberg-ddl/default_string`
- `sql-case:iceberg-ddl/default_varbinary`
- `sql-case:iceberg-ddl/iceberg_rest_v3_default_columns`
- `sql-case:iceberg-ddl/v3_default_add_column_existing_data`
- `sql-case:iceberg-ddl/v3_default_alter_v2_rejected`
- `sql-case:iceberg-ddl/v3_default_bounded_character`
- `sql-case:iceberg-ddl/v3_default_complex_type_rejected`
- `sql-case:iceberg-ddl/v3_default_create_table`
- `sql-case:iceberg-ddl/v3_default_decimal_scale_mismatch`
- `sql-case:iceberg-ddl/v3_default_insert_select`
- `sql-case:iceberg-ddl/v3_default_null_on_v2`
- `sql-case:iceberg-ddl/v3_default_positional_count_mismatch`
- `sql-case:iceberg-ddl/v3_default_primitive_types`
- `sql-case:iceberg-ddl/v3_default_v2_rejected`

**System primary**

- `system-scenario:connector/iceberg-complex-defaults` · [definition](../system-test-runner/src/scenarios/iceberg_complex_defaults.rs)

**System secondary**

- `system-scenario:auth-g4/policy-insert` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)

### `iceberg.delete`

Iceberg delete planning, applicability, and row removal

Applying already-published delete records during scans belongs to iceberg.delete-read.

**SQL primary**

- `sql-case:iceberg-dml/datetime_microsecond_precision_delete`
- `sql-case:iceberg-dml/delete_complex_where`
- `sql-case:iceberg-dml/delete_data_file_rows_span_chunks`
- `sql-case:iceberg-dml/delete_in_list`
- `sql-case:iceberg-dml/delete_is_null`
- `sql-case:iceberg-dml/delete_no_match`
- `sql-case:iceberg-dml/delete_non_key_col`
- `sql-case:iceberg-dml/dv_delete_distributed`
- `sql-case:iceberg-dml/equality_delete_schema_evolution`
- `sql-case:iceberg-dml/iceberg_rest_distributed_delete`
- `sql-case:iceberg-dml/metadata_delete_writer_partitions`
- `sql-case:iceberg-dml/partition_evolution_delete`
- `sql-case:iceberg-dml/partition_evolution_v3_delete`
- `sql-case:iceberg-dml/rwm18_delete_without_where`
- `sql-case:iceberg-dml/rwm18_explain_delete`
- `sql-case:iceberg-dml/rwm18_metadata_delete_existing_deletes`
- `sql-case:iceberg-dml/rwm18_metadata_delete_identity`
- `sql-case:iceberg-dml/rwm18_metadata_delete_nanosecond_transform`
- `sql-case:iceberg-dml/rwm18_metadata_delete_null_partition`
- `sql-case:iceberg-dml/rwm18_metadata_delete_partition_evolution`
- `sql-case:iceberg-dml/rwm18_metadata_delete_row_level_fallback`
- `sql-case:iceberg-dml/rwm18_metadata_delete_transforms`
- `sql-case:iceberg-dml/rwm18_read_absorption`
- `sql-case:iceberg-dml/sqlx2_delete_unsupported_predicate_rejected`

**System primary**

- `system-scenario:auth-g4/policy-mutations` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)

### `iceberg.delete-read`

Application of Iceberg delete records to reads across formats and snapshots

**SQL secondary**

- `sql-case:iceberg-compatibility/spark_rest_minio_orc_deletes`
- `sql-case:iceberg-compatibility/spark_rest_minio_orc_pruning`

**System primary**

- `system-scenario:connector/iceberg-delete-applicability` · [definition](../system-test-runner/src/scenarios/iceberg_delete_applicability.rs)
- `system-scenario:connector/iceberg-delete-warm-concurrent` · [definition](../system-test-runner/src/scenarios/iceberg_delete_warm.rs)
- `system-scenario:connector/iceberg-large-read-default` · [definition](../system-test-runner/src/scenarios/iceberg_large_read.rs)
- `system-scenario:connector/iceberg-split-replay` · [definition](../system-test-runner/src/scenarios/iceberg_large_read.rs)
- `system-scenario:connector/iceberg-static-read-expanded` · [definition](../system-test-runner/src/scenarios/iceberg_large_read.rs)

### `iceberg.dml`

Iceberg insert, update, merge, and write-side value adaptation

**SQL primary**

- `sql-case:iceberg-dml/connector_data_mutation_add_files`
- `sql-case:iceberg-dml/connector_data_mutation_add_files_legacy_layouts`
- `sql-case:iceberg-dml/connector_data_mutation_add_files_nested`
- `sql-case:iceberg-dml/create_insert_select`
- `sql-case:iceberg-dml/ctas`
- `sql-case:iceberg-dml/date_datetime_insert_select`
- `sql-case:iceberg-dml/datetime_insert_values`
- `sql-case:iceberg-dml/datetime_invalid_literal_sanitize_insert_select`
- `sql-case:iceberg-dml/datetime_timezone_normalization_insert_select`
- `sql-case:iceberg-dml/decimal_insert_select`
- `sql-case:iceberg-dml/decimal_overflow_to_null_insert_select`
- `sql-case:iceberg-dml/decimal_rounding_insert_select`
- `sql-case:iceberg-dml/deep_nested_mor`
- `sql-case:iceberg-dml/dml_admission_errors`
- `sql-case:iceberg-dml/insert_delete_select`
- `sql-case:iceberg-dml/insert_exact_numeric_input`
- `sql-case:iceberg-dml/insert_implicit_varchar_varbinary_rejected`
- `sql-case:iceberg-dml/insert_values_select_repeated`
- `sql-case:iceberg-dml/int_insert_cast`
- `sql-case:iceberg-dml/merge_insert_row_id_unique`
- `sql-case:iceberg-dml/merge_into_matched_delete`
- `sql-case:iceberg-dml/merge_into_matched_delete_insert`
- `sql-case:iceberg-dml/merge_into_mor`
- `sql-case:iceberg-dml/merge_into_upsert_delete`
- `sql-case:iceberg-dml/merge_multiple_matches`
- `sql-case:iceberg-dml/mor_lineage_sequence_inheritance`
- `sql-case:iceberg-dml/none_write_mode`
- `sql-case:iceberg-dml/null_insert_select`
- `sql-case:iceberg-dml/partitioned_insert`
- `sql-case:iceberg-dml/rwm12_empty_row_mutations`
- `sql-case:iceberg-dml/sqlx2_mor_update_from_duplicate_source_rejected`
- `sql-case:iceberg-dml/sqlx2_update_from_source`
- `sql-case:iceberg-dml/struct_named_metadata_value`
- `sql-case:iceberg-dml/table_lifecycle`
- `sql-case:iceberg-dml/trc6c_temporal_map_assignment`
- `sql-case:iceberg-dml/truncate`
- `sql-case:iceberg-dml/update_assignment_conversion`
- `sql-case:iceberg-dml/update_mor`
- `sql-case:iceberg-dml/update_multi_file`
- `sql-case:iceberg-dml/v3_lineage_without_property`
- `sql-case:iceberg-dml/variant_insert`
- `sql-case:iceberg-dml/variant_mutations`
- `sql-case:iceberg-dml/write_adaptation_types`
- `sql-case:iceberg-rest/iceberg_rest_ctas_many_files`
- `sql-case:iceberg-rest/iceberg_rest_distributed_insert_append`
- `sql-case:iceberg-rest/iceberg_rest_insert_select`
- `sql-case:iceberg-rest/iceberg_rest_standard_ctas`
- `sql-case:iceberg-rest/iceberg_rest_update_merge`
- `sql-case:iceberg-rest/timestamp_ns_roundtrip`
- `sql-case:iceberg-rest/trc6c_temporal_ctas`
- `sql-case:iceberg-rest/trino_prepared_write`

**System primary**

- `system-scenario:auth-g2/actions` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-insert` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:connector/iceberg-large-schema-statements` · [definition](../system-test-runner/src/scenarios/iceberg_large_schema.rs)

**System secondary**

- `system-scenario:auth-g3/view-access` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-mutations` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:connector/distributed-writer-row-level` · [definition](../system-test-runner/src/scenarios/distributed_writer.rs)
- `system-scenario:connector/distributed-writer-row-level-small-slots` · [definition](../system-test-runner/src/scenarios/distributed_writer.rs)
- `system-scenario:connector/iceberg-complex-defaults` · [definition](../system-test-runner/src/scenarios/iceberg_complex_defaults.rs)
- `system-scenario:connector/rest-table-handoff` · [definition](../system-test-runner/src/scenarios/rest_handoff.rs)
- `system-scenario:oauth/table-storage-credentials` · [definition](../system-test-runner/src/scenarios/oauth/table_storage.rs)

### `iceberg.interop`

Iceberg metadata and data compatibility across engines

**SQL primary**

- `sql-case:iceberg-compatibility/append_without_sketches_keeps_ndv`
- `sql-case:iceberg-compatibility/composite_scan_units`
- `sql-case:iceberg-compatibility/java_uuid_write`
- `sql-case:iceberg-compatibility/java_variant_bounds_hint`
- `sql-case:iceberg-compatibility/java_variant_dv_delete`
- `sql-case:iceberg-compatibility/java_variant_nested_projection`
- `sql-case:iceberg-compatibility/java_variant_shredded_read`
- `sql-case:iceberg-compatibility/java_variant_timestamp_render`
- `sql-case:iceberg-compatibility/java_variant_unshredded_read`
- `sql-case:iceberg-compatibility/novarocks_affine_write_read_by_spark`
- `sql-case:iceberg-compatibility/novarocks_mor_lineage_spark_read`
- `sql-case:iceberg-compatibility/novarocks_rest_minio_v2_position_delete_read_by_spark`
- `sql-case:iceberg-compatibility/row_group_scan_units`
- `sql-case:iceberg-compatibility/rwm16_append_manifests_read_by_spark`
- `sql-case:iceberg-compatibility/rwm16_row_delta_manifests_read_by_spark`
- `sql-case:iceberg-compatibility/rwm18_metadata_delete_read_by_spark`
- `sql-case:iceberg-compatibility/spark_fixed_width_writes`
- `sql-case:iceberg-compatibility/spark_multi_dv_puffin_novarocks_dml`
- `sql-case:iceberg-compatibility/spark_rest_delete_applicability`
- `sql-case:iceberg-compatibility/spark_rest_delete_materialization`
- `sql-case:iceberg-compatibility/spark_rest_manifest_historical_encoding`
- `sql-case:iceberg-compatibility/spark_rest_manifest_lineage_mixed`
- `sql-case:iceberg-compatibility/spark_rest_minio_orc_deletes`
- `sql-case:iceberg-compatibility/spark_rest_minio_orc_nested`
- `sql-case:iceberg-compatibility/spark_rest_minio_orc_pruning`
- `sql-case:iceberg-compatibility/spark_rest_minio_orc_scalars`
- `sql-case:iceberg-compatibility/spark_rest_minio_orc_scan`
- `sql-case:iceberg-compatibility/spark_rest_minio_v3_complex_nested`
- `sql-case:iceberg-compatibility/spark_rest_minio_v3_metadata_tables`
- `sql-case:iceberg-compatibility/spark_rest_minio_v3_partition_evolution`
- `sql-case:iceberg-compatibility/spark_rest_minio_v3_partition_read`
- `sql-case:iceberg-compatibility/spark_rest_minio_v3_primitive_types`
- `sql-case:iceberg-compatibility/spark_rest_minio_v3_read`
- `sql-case:iceberg-compatibility/spark_rest_minio_v3_refs_time_travel`
- `sql-case:iceberg-compatibility/spark_rest_minio_v3_row_level_delete`
- `sql-case:iceberg-compatibility/spark_rest_minio_v3_schema_evolution`
- `sql-case:iceberg-compatibility/spark_rest_minio_v3_schema_readd`
- `sql-case:iceberg-compatibility/spark_rest_minio_v3_timestamp_ns`
- `sql-case:iceberg-compatibility/spark_rest_minio_v3_update_merge`
- `sql-case:iceberg-compatibility/spark_v2_upgrade_lineage_mor`
- `sql-case:iceberg-compatibility/timestamptz_write_adaptation`
- `sql-case:iceberg-compatibility/trc6c_temporal_add_files_range`
- `sql-case:iceberg-compatibility/v2_upgrade_first_novarocks_write`
- `sql-case:iceberg-compatibility/variant_write`
- `sql-case:iceberg-compatibility/writer_wide_page`
- `sql-case:iceberg-hms/iceberg_hms_read_only_compatibility`

**SQL secondary**

- `sql-case:trino-reference/iceberg_table_changes_window`

**System primary**

- `system-scenario:connector/aws-hms-read` · [definition](../system-test-runner/src/scenarios/aws_hms.rs)
- `system-scenario:connector/hive-iceberg-hms-cutover` · [definition](../system-test-runner/src/scenarios/hive_iceberg_hms_cutover.rs)

**System secondary**

- `system-scenario:connector/iceberg-complex-defaults` · [definition](../system-test-runner/src/scenarios/iceberg_complex_defaults.rs)

### `iceberg.metadata`

Iceberg metadata projections and snapshot or manifest inspection

**SQL primary**

- `sql-case:iceberg/iceberg_metadata_entries`
- `sql-case:iceberg/iceberg_metadata_files`
- `sql-case:iceberg/iceberg_metadata_history`
- `sql-case:iceberg/iceberg_metadata_manifests`
- `sql-case:iceberg/iceberg_metadata_partitions`
- `sql-case:iceberg/iceberg_metadata_refs`
- `sql-case:iceberg/iceberg_metadata_snapshots`
- `sql-case:iceberg/iceberg_snapshot_summary_totals`
- `sql-case:iceberg/novarocks_full_metadata_depth64`
- `sql-case:iceberg/novarocks_history_future_partition_source`
- `sql-case:iceberg/optimize_schema_change`

**System primary**

- `system-scenario:auth-g4/policy-metadata` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)

**System secondary**

- `system-scenario:auth-g2/metadata` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:connector/hive-show-create` · [definition](../system-test-runner/src/scenarios/hive_show_create.rs)

### `iceberg.partitioning`

Iceberg partition specs and evolution of partition transforms

**SQL primary**

- `sql-case:iceberg-ddl/partition_evolution_basic`
- `sql-case:iceberg-ddl/partition_evolution_replace`
- `sql-case:iceberg-ddl/partition_evolution_unsupported`

**SQL secondary**

- `sql-case:iceberg-ddl/schema_evolution_date_to_timestamp_widen`

### `iceberg.pruning`

Iceberg file, manifest, and partition elimination during scans

**SQL primary**

- `sql-case:iceberg/iceberg_min_max_opt`
- `sql-case:iceberg/iceberg_scan_pruning_correctness`
- `sql-case:iceberg/runtime_file_pruning`

**SQL secondary**

- `sql-case:iceberg-compatibility/spark_rest_minio_orc_pruning`
- `sql-case:tpc-h/lineitem_calendar_pruning`

**System primary**

- `system-scenario:connector/iceberg-manifest-pruning` · [definition](../system-test-runner/src/scenarios/iceberg_manifest_pruning.rs)
- `system-scenario:connector/predicate-page-index-pruning` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:connector/static-page-index-defaults` · [definition](../system-test-runner/src/scenarios/connector.rs)

**System secondary**

- `system-scenario:connector/iceberg-progressive-discovery` · [definition](../system-test-runner/src/scenarios/iceberg_progressive_discovery.rs)

### `iceberg.publication`

Iceberg commit validation, conflict handling, and snapshot publication

**SQL primary**

- `sql-case:iceberg-publication/append_reprepare`
- `sql-case:iceberg-publication/branch_delete_lost_reply`
- `sql-case:iceberg-publication/calendar_merge_conflict`
- `sql-case:iceberg-publication/calendar_metadata_append`
- `sql-case:iceberg-publication/calendar_row_delete_serializable`
- `sql-case:iceberg-publication/calendar_row_delete_snapshot`
- `sql-case:iceberg-publication/calendar_update_conflict`
- `sql-case:iceberg-publication/calendar_update_disjoint`
- `sql-case:iceberg-publication/ctas_contracts`
- `sql-case:iceberg-publication/ctas_publication_failures`
- `sql-case:iceberg-publication/dangling_dv`
- `sql-case:iceberg-publication/disjoint_partitions`
- `sql-case:iceberg-publication/format_upgrade`
- `sql-case:iceberg-publication/insert_concurrency`
- `sql-case:iceberg-publication/metadata_delete_append`
- `sql-case:iceberg-publication/metadata_delete_concurrent_delete`
- `sql-case:iceberg-publication/metadata_delete_evolution_conflict`
- `sql-case:iceberg-publication/month_transform`
- `sql-case:iceberg-publication/optimize_add_column`
- `sql-case:iceberg-publication/optimize_competing_rewrite`
- `sql-case:iceberg-publication/optimize_contention`
- `sql-case:iceberg-publication/optimize_default_spec_change`
- `sql-case:iceberg-publication/optimize_disjoint_append`
- `sql-case:iceberg-publication/optimize_equality_scope`
- `sql-case:iceberg-publication/optimize_expired_start`
- `sql-case:iceberg-publication/optimize_position_delete`
- `sql-case:iceberg-publication/read_dependency_conflict`
- `sql-case:iceberg-publication/retries_exhausted`
- `sql-case:iceberg-publication/rewrite_removes_target`
- `sql-case:iceberg-publication/rollback_start`
- `sql-case:iceberg-publication/serializable_append`
- `sql-case:iceberg-publication/snapshot_append`
- `sql-case:iceberg-publication/standard_rest_ctas`
- `sql-case:iceberg-publication/truncate_append`
- `sql-case:iceberg-publication/truncate_commit_unknown`
- `sql-case:iceberg-publication/truncate_concurrent_delete`
- `sql-case:iceberg-publication/truncate_contention`
- `sql-case:iceberg-publication/update_replaced_file`
- `sql-case:iceberg-publication/update_vs_delete`
- `sql-case:iceberg-publication/v2_delete_same_row`
- `sql-case:iceberg-publication/v3_delete_same_file`

**System primary**

- `system-scenario:catalog-publication/atomic-replacement` · [definition](../system-test-runner/src/scenarios/catalog_publication.rs)
- `system-scenario:connector/glue-native-publication` · [definition](../system-test-runner/src/scenarios/glue_native_publication.rs)

**System secondary**

- `system-scenario:connector/iceberg-complex-defaults` · [definition](../system-test-runner/src/scenarios/iceberg_complex_defaults.rs)
- `system-scenario:oauth/rest-user-sessions` · [definition](../system-test-runner/src/scenarios/oauth/rest_user_sessions.rs)
- `system-scenario:oauth/table-storage-credentials` · [definition](../system-test-runner/src/scenarios/oauth/table_storage.rs)

### `iceberg.read`

Iceberg scan results, lineage, and data decoding

**SQL primary**

- `sql-case:iceberg/group_by_aggregate`
- `sql-case:iceberg/iceberg_in_list_predicate`
- `sql-case:iceberg/iceberg_read_block_output_policy`
- `sql-case:iceberg/iceberg_read_semantics_equality_partition`
- `sql-case:iceberg/iceberg_read_semantics_row_lineage_evolution`
- `sql-case:iceberg/iceberg_rest_cardinality`
- `sql-case:iceberg/iceberg_v3_row_lineage_uniqueness`
- `sql-case:iceberg/tablesample_system`
- `sql-case:iceberg/temporal_predicate_pruning`
- `sql-case:iceberg/two_part_name_select`
- `sql-case:iceberg/variant_get`
- `sql-case:iceberg/variant_relational_keys`

**SQL secondary**

- `sql-case:iceberg-compatibility/spark_rest_minio_orc_nested`

**System primary**

- `system-scenario:connector/iceberg-cold-projection` · [definition](../system-test-runner/src/scenarios/iceberg_progressive_discovery/cold_projection.rs)
- `system-scenario:connector/iceberg-file-generation` · [definition](../system-test-runner/src/scenarios/iceberg_file_generation.rs)
- `system-scenario:connector/iceberg-progressive-discovery` · [definition](../system-test-runner/src/scenarios/iceberg_progressive_discovery.rs)
- `system-scenario:connector/iceberg-scan-data` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:iceberg/multi-file-range-reads` · [definition](../system-test-runner/src/scenarios/iceberg_range_reads.rs)
- `system-scenario:iceberg/orc-range-reads` · [definition](../system-test-runner/src/scenarios/iceberg_range_reads.rs)
- `system-scenario:iceberg/short-range-concurrent` · [definition](../system-test-runner/src/scenarios/iceberg_range_reads.rs)

**System secondary**

- `system-scenario:auth-g2/change-window` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g2/metadata` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-events` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:connector/iceberg-complex-defaults` · [definition](../system-test-runner/src/scenarios/iceberg_complex_defaults.rs)
- `system-scenario:connector/iceberg-large-schema-statements` · [definition](../system-test-runner/src/scenarios/iceberg_large_schema.rs)
- `system-scenario:oauth/table-storage-credentials` · [definition](../system-test-runner/src/scenarios/oauth/table_storage.rs)

### `iceberg.refs`

Iceberg branches, tags, and historical snapshot resolution

**SQL primary**

- `sql-case:iceberg/branch_write`
- `sql-case:iceberg/iceberg_branch_tag_ddl`
- `sql-case:iceberg/iceberg_rest_branch_tag_ddl`
- `sql-case:iceberg/iceberg_rest_time_travel`
- `sql-case:iceberg/iceberg_time_travel_select`
- `sql-case:iceberg/iceberg_v3_branch_row_lineage`
- `sql-case:iceberg/time_travel_unreferenced_snapshot_schema`
- `sql-case:iceberg/update_branch_sequence`

**System secondary**

- `system-scenario:auth-g2/actions` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-mutations` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:connector/distributed-writer-row-level` · [definition](../system-test-runner/src/scenarios/distributed_writer.rs)

### `iceberg.rest`

Iceberg REST catalog integration and request behavior

**System primary**

- `system-scenario:auth-g1/connector-identity` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:connector/rest-sigv4` · [definition](../system-test-runner/src/scenarios/rest_sigv4.rs)
- `system-scenario:connector/rest-sigv4-vended` · [definition](../system-test-runner/src/scenarios/rest_sigv4_vended.rs)
- `system-scenario:connector/rest-table-handoff` · [definition](../system-test-runner/src/scenarios/rest_handoff.rs)
- `system-scenario:connector/role-local-rest-identity` · [definition](../system-test-runner/src/scenarios/role_local_rest_identity.rs)
- `system-scenario:connector/vended-credential-late-close` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:connector/vended-credential-read-write` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:connector/vended-credential-refresh` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:connector/vended-credential-targeted-deadline` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:connector/vended-credential-unreachable` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:oauth/explicit-catalog-credentials` · [definition](../system-test-runner/src/scenarios/oauth/explicit_catalog_credentials.rs)
- `system-scenario:oauth/rest-user-sessions` · [definition](../system-test-runner/src/scenarios/oauth/rest_user_sessions.rs)
- `system-scenario:oauth/table-storage-credentials` · [definition](../system-test-runner/src/scenarios/oauth/table_storage.rs)

**System secondary**

- `system-scenario:auth-g3/mv-ownership` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g3/view-commands` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:connector/vended-credential-write-outcome` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:mv/concurrent-refresh-auto-expiry` · [definition](../system-test-runner/src/scenarios/mv_recovery/snapshot_expiration.rs)
- `system-scenario:mv/manual-maintenance` · [definition](../system-test-runner/src/scenarios/mv_recovery/manual_maintenance.rs)
- `system-scenario:mv/manual-maintenance-failures` · [definition](../system-test-runner/src/scenarios/mv_recovery/manual_maintenance.rs)
- `system-scenario:mv/manual-maintenance-files` · [definition](../system-test-runner/src/scenarios/mv_recovery/manual_maintenance.rs)
- `system-scenario:mv/refresh-snapshot-expiration` · [definition](../system-test-runner/src/scenarios/mv_recovery/snapshot_expiration.rs)
- `system-scenario:mv/refresh-snapshot-expiration-disabled` · [definition](../system-test-runner/src/scenarios/mv_recovery/snapshot_expiration.rs)
- `system-scenario:mv/rewrite-index-external-changes` · [definition](../system-test-runner/src/scenarios/mv_recovery/reconciliation/external.rs)
- `system-scenario:oauth/migration-sql-catalog` · [definition](../system-test-runner/src/scenarios/oauth/migration_sql_catalog.rs)
- `system-scenario:rpc-trust/vended-credential-transport-parity` · [definition](../system-test-runner/src/scenarios/rpc_trust.rs)
- `system-scenario:rpc-trust/vended-credential-transport-parity-automatic` · [definition](../system-test-runner/src/scenarios/rpc_trust.rs)
- `system-scenario:rpc-trust/vended-credential-transport-parity-pem` · [definition](../system-test-runner/src/scenarios/rpc_trust.rs)

### `iceberg.schema`

Iceberg field evolution, stable identity, and supported type changes

**SQL primary**

- `sql-case:iceberg-ddl/add_column_count_star`
- `sql-case:iceberg-ddl/add_drop_field_array`
- `sql-case:iceberg-ddl/add_drop_field_struct`
- `sql-case:iceberg-ddl/drop_add_same_name_field`
- `sql-case:iceberg-ddl/drop_last_field`
- `sql-case:iceberg-ddl/iceberg_rest_schema_evolution`
- `sql-case:iceberg-ddl/schema_evolution_array_map_widen`
- `sql-case:iceberg-ddl/schema_evolution_date_to_timestamp_widen`
- `sql-case:iceberg-ddl/schema_evolution_decimal_widen`
- `sql-case:iceberg-ddl/schema_evolution_local`
- `sql-case:iceberg-ddl/schema_evolution_nested`
- `sql-case:iceberg-ddl/schema_evolution_nullability`
- `sql-case:iceberg-ddl/schema_evolution_reorder`
- `sql-case:iceberg-ddl/schema_evolution_s3`
- `sql-case:iceberg-ddl/schema_evolution_widen_reject`

**SQL secondary**

- `sql-case:iceberg-compatibility/spark_rest_minio_orc_nested`
- `sql-case:iceberg-ddl/default_date`

**System secondary**

- `system-scenario:connector/iceberg-complex-defaults` · [definition](../system-test-runner/src/scenarios/iceberg_complex_defaults.rs)

### `join`

Join matching, multiplicity, null semantics, and outer row preservation

**SQL primary**

- `sql-case:join/b7e_composite_predicate_routes`
- `sql-case:join/composite_mark_relation`
- `sql-case:join/f7_json_join_keys`
- `sql-case:join/join_alias_scope`
- `sql-case:join/join_apply_to_join`
- `sql-case:join/join_array_not_in_element_null`
- `sql-case:join/join_array_type`
- `sql-case:join/join_b3_composite_naa_scope_and_eligibility`
- `sql-case:join/join_bucket_shuffle_right_outer_equivalence`
- `sql-case:join/join_composite_in_unknown`
- `sql-case:join/join_cross_join_small`
- `sql-case:join/join_direct_mapping`
- `sql-case:join/join_duplicate_key_multiplicity`
- `sql-case:join/join_eliminate_with_constant`
- `sql-case:join/join_exists_subquery_semantics`
- `sql-case:join/join_fixed_size`
- `sql-case:join/join_fixed_size_string`
- `sql-case:join/join_force_partition_hash`
- `sql-case:join/join_full_outer_null_fill`
- `sql-case:join/join_full_outer_with_using`
- `sql-case:join/join_inner_basic`
- `sql-case:join/join_inner_with_residual_predicate`
- `sql-case:join/join_interleaving`
- `sql-case:join/join_ip_address`
- `sql-case:join/join_large_in_predicate`
- `sql-case:join/join_lateral`
- `sql-case:join/join_lazy_materialize`
- `sql-case:join/join_left_anti_basic`
- `sql-case:join/join_left_outer_null_fill`
- `sql-case:join/join_left_outer_residual_nullable`
- `sql-case:join/join_left_semi_basic`
- `sql-case:join/join_linear_chained`
- `sql-case:join/join_m1_selection_residual_semantics`
- `sql-case:join/join_m1_semi_anti_null_slots`
- `sql-case:join/join_map_type`
- `sql-case:join/join_multi_key_null_semantics`
- `sql-case:join/join_non_finite_float_key_null_semantics`
- `sql-case:join/join_not_exists_subquery_semantics`
- `sql-case:join/join_not_in_correlated_conjunct_null_aware`
- `sql-case:join/join_not_in_with_null`
- `sql-case:join/join_not_in_without_null`
- `sql-case:join/join_null_aware_anti`
- `sql-case:join/join_null_key_inner_no_match`
- `sql-case:join/join_null_key_left_outer`
- `sql-case:join/join_null_safe_equal`
- `sql-case:join/join_null_safe_equal_match`
- `sql-case:join/join_one_key`
- `sql-case:join/join_partition`
- `sql-case:join/join_partition_hash`
- `sql-case:join/join_predicate_expr_reuse`
- `sql-case:join/join_predicate_move_around`
- `sql-case:join/join_pruned_partition`
- `sql-case:join/join_pruned_right_outer_bucket_shuffle`
- `sql-case:join/join_range_direct_mapping`
- `sql-case:join/join_reorder_no_op_invocations`
- `sql-case:join/join_retained_reverse_shared_ctes`
- `sql-case:join/join_right_anti_basic`
- `sql-case:join/join_right_outer_null_fill`
- `sql-case:join/join_right_outer_runtime_empty_build`
- `sql-case:join/join_right_semi_basic`
- `sql-case:join/join_right_semi_residual_predicate`
- `sql-case:join/join_self_join_hash`
- `sql-case:join/join_self_join_nljoin`
- `sql-case:join/join_skew`
- `sql-case:join/join_skew_v2`
- `sql-case:join/join_struct_type`
- `sql-case:join/join_test_nest_loop_join`
- `sql-case:join/join_three_table_chain`
- `sql-case:join/join_using_comprehensive`
- `sql-case:join/join_with_exception`
- `sql-case:join/join_with_other_predicate`
- `sql-case:join/join_with_using`
- `sql-case:join/nearest_join`
- `sql-case:join/push_topn_through_outer_join_result`
- `sql-case:join/temporal_zoned_shuffle`

**System primary**

- `system-scenario:join/nearest-distributed` · [definition](../system-test-runner/src/scenarios/nearest_join.rs)

**System secondary**

- `system-scenario:connector/hive-dynamic-open` · [definition](../system-test-runner/src/scenarios/hive_dynamic_open.rs)
- `system-scenario:subquery/correlated-membership` · [definition](../system-test-runner/src/scenarios/correlated_membership.rs)

### `json`

JSON value identity, field and path access, and SQL conversion semantics

**SQL primary**

- `sql-case:complex-type/f7_json_relations`
- `sql-case:complex-type/json_list_semantic_schema`
- `sql-case:complex-type/json_path_array_lambda`
- `sql-case:complex-type/trc11_legacy_json_exchange`
- `sql-case:function/json_path_scalar`
- `sql-case:function/trc11_legacy_json`
- `sql-case:sql-reject/json_path_analyze_error`

**System primary**

- `system-scenario:json/membership-cancel` · [definition](../system-test-runner/src/scenarios/json_membership.rs)
- `system-scenario:json/membership-capacity` · [definition](../system-test-runner/src/scenarios/json_membership.rs)
- `system-scenario:json/membership-full-eos` · [definition](../system-test-runner/src/scenarios/json_membership.rs)
- `system-scenario:json/relational-keys` · [definition](../system-test-runner/src/scenarios/json_membership/relational.rs)

### `limit`

LIMIT and OFFSET row counts, including distributed execution stages

Ordered Top-N selection belongs to sort; its optimizer rewrites belong to optimizer.topn.

**SQL primary**

- `sql-case:limit/fetch_first`
- `sql-case:limit/fetch_with_ties`
- `sql-case:limit/limit_global_distributed`
- `sql-case:limit/limit_offset_basic`

**SQL secondary**

- `sql-case:cte/cte_multicast_branch_withdrawal`

**System primary**

- `system-scenario:limit/distributed-stages` · [definition](../system-test-runner/src/scenarios/query_lifecycle/distributed_limit.rs)
- `system-scenario:limit/zero-before-sender-create` · [definition](../system-test-runner/src/scenarios/query_lifecycle/limit_zero.rs)

### `mv.admission`

Materialized view definition eligibility and explicit capability rejection

**SQL primary**

- `sql-case:materialized-view/b8a_mv_definition_effects`
- `sql-case:materialized-view/iceberg_backed_mv_pk_invalid`
- `sql-case:materialized-view/iceberg_ivm_source_v2_admission`
- `sql-case:materialized-view/iceberg_rest_mv_ddl_errors`
- `sql-case:materialized-view/iceberg_rest_mv_storage_capability_required`
- `sql-case:materialized-view/mv_dbt_trino_shapes`
- `sql-case:materialized-view/mv_full_join_shapes`
- `sql-case:materialized-view/mv_full_union_shapes`
- `sql-case:materialized-view/mv_general_full_query`
- `sql-case:materialized-view/mv_source_format_admission`
- `sql-case:materialized-view/mv_view_persistence_admission`
- `sql-case:materialized-view/trino_mv_aggregate_admission`
- `sql-case:mv-storage/mv_manual_maintenance`

**System primary**

- `system-scenario:auth-g2/mv-transition` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g3/mv-maintenance` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-nested` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)

### `mv.aggregate`

Incremental aggregate state, repair, and refresh continuation

**SQL primary**

- `sql-case:iceberg-ivm/mv_aggregate_state_pause`

**SQL secondary**

- `sql-case:mv-storage/mv_manual_maintenance`

**System primary**

- `system-scenario:mv/aggregate-reset-cold-continuation` · [definition](../system-test-runner/src/scenarios/mv_recovery/private_aggregate/l3_cold.rs)
- `system-scenario:mv/aggregate-state-pause` · [definition](../system-test-runner/src/scenarios/mv_recovery/private_aggregate/conformance.rs)
- `system-scenario:mv/private-aggregate-conformance/bigint-avg` · [definition](../system-test-runner/src/scenarios/mv_recovery/private_aggregate/conformance.rs)
- `system-scenario:mv/private-aggregate-conformance/empty-repair-scope` · [definition](../system-test-runner/src/scenarios/mv_recovery/private_aggregate/conformance.rs)
- `system-scenario:mv/private-aggregate-conformance/floating-extrema-full` · [definition](../system-test-runner/src/scenarios/mv_recovery/private_aggregate/conformance.rs)
- `system-scenario:mv/private-aggregate-conformance/hll-default` · [definition](../system-test-runner/src/scenarios/mv_recovery/private_aggregate/conformance.rs)
- `system-scenario:mv/private-aggregate-conformance/hll-explicit` · [definition](../system-test-runner/src/scenarios/mv_recovery/private_aggregate/conformance.rs)
- `system-scenario:mv/private-aggregate-conformance/hll-explicit-p14` · [definition](../system-test-runner/src/scenarios/mv_recovery/private_aggregate/conformance.rs)
- `system-scenario:mv/private-aggregate-conformance/integral-extrema` · [definition](../system-test-runner/src/scenarios/mv_recovery/private_aggregate/conformance.rs)
- `system-scenario:mv/private-aggregate-conformance/join-empty-repair-scope` · [definition](../system-test-runner/src/scenarios/mv_recovery/private_aggregate/conformance.rs)
- `system-scenario:mv/private-aggregate-conformance/present-repair-scope` · [definition](../system-test-runner/src/scenarios/mv_recovery/private_aggregate/conformance.rs)

**System secondary**

- `system-scenario:auth-g3/mv-refresh` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-refresh` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-state` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)

### `mv.lifecycle`

Materialized view creation, discovery, administration, and dependency lifecycle

**SQL primary**

- `sql-case:materialized-view/iceberg_backed_mv_basic_lifecycle`
- `sql-case:materialized-view/iceberg_ivm_drop_base_with_mv`
- `sql-case:materialized-view/iceberg_ivm_mv_dependency_graph`
- `sql-case:materialized-view/lake_native_mv_smoke`
- `sql-case:materialized-view/materialized_view_states_contract`
- `sql-case:materialized-view/mv_lifecycle_edges`
- `sql-case:materialized-view/mv_public_view_lifecycle`
- `sql-case:materialized-view/mv_view_source_choices`
- `sql-case:mv-storage/mv_catalog_discovery_isolation`
- `sql-case:mv-storage/mv_catalog_isolation`

**System primary**

- `system-scenario:auth-g3/mv-ownership` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:catalog-state/drop-with-mv-reference` · [definition](../system-test-runner/src/scenarios/catalog_state.rs)
- `system-scenario:mv/base-identity-replacement` · [definition](../system-test-runner/src/scenarios/mv_recovery.rs)

### `mv.publication`

Materialized view visibility, publication conflicts, and verification

**SQL primary**

- `sql-case:iceberg-ivm/iceberg_mv_delete_verification_insufficient`
- `sql-case:mv-storage/iceberg_ivm_empty_delta_metadata_only`
- `sql-case:mv-storage/iceberg_ivm_refresh_policy_metadata`
- `sql-case:mv-storage/mv_atomic_repartition`
- `sql-case:mv-storage/mv_known_committed_crash`
- `sql-case:mv-storage/mv_publication_external_held`
- `sql-case:mv-storage/mv_publication_full_refresh_retry`
- `sql-case:mv-storage/mv_publication_incremental_external_held`
- `sql-case:mv-storage/mv_publication_incremental_storage_moved`
- `sql-case:mv-storage/mv_publication_metadata_only_external_held`
- `sql-case:mv-storage/mv_publication_repartition_external_held`
- `sql-case:mv-storage/mv_publication_service_occ_conflict`
- `sql-case:mv-storage/mv_storage_contract_external_cleanup`
- `sql-case:mv-storage/mv_storage_contract_frozen_external_main`
- `sql-case:mv-storage/mv_storage_contract_metadata_only_publication`
- `sql-case:mv-storage/mv_storage_contract_physical_occ_conflict`
- `sql-case:mv-storage/mv_storage_contract_shared_document_revisions`
- `sql-case:mv-storage/spark_mv_pending_external_maintenance`

**System primary**

- `system-scenario:mv/current-dependency-recheck` · [definition](../system-test-runner/src/scenarios/mv_recovery.rs)
- `system-scenario:mv/first-refresh-staging` · [definition](../system-test-runner/src/scenarios/mv_recovery.rs)

**System secondary**

- `system-scenario:auth-g3/mv-refresh` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-append` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-refresh` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-rewrite` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-sources` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-state` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)

### `mv.recovery`

Materialized view reconstruction and recovery after interrupted or lost state

**SQL primary**

- `sql-case:mv-storage/mv_definition_recovery`
- `sql-case:mv-storage/mv_lake_wipe_rebuild`
- `sql-case:mv-storage/mv_retain_restart`
- `sql-case:mv-storage/mv_runtime_forget_and_fifo`
- `sql-case:mv-storage/mv_storage_contract_half_publication`
- `sql-case:mv-storage/mv_storage_contract_late_discovery`
- `sql-case:mv-storage/mv_storage_contract_refresh_commit_unknown`
- `sql-case:mv-storage/mv_wipe_restart`

**System primary**

- `system-scenario:auth-g4/policy-state` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:mv/content-deployment-budget` · [definition](../system-test-runner/src/scenarios/mv_recovery.rs)
- `system-scenario:mv/lake-restart` · [definition](../system-test-runner/src/scenarios/mv_recovery.rs)
- `system-scenario:mv/name-grace-restart` · [definition](../system-test-runner/src/scenarios/mv_recovery.rs)
- `system-scenario:mv/staged-published-recovery` · [definition](../system-test-runner/src/scenarios/mv_recovery.rs)

**System secondary**

- `system-scenario:mv/concurrent-refresh-auto-expiry` · [definition](../system-test-runner/src/scenarios/mv_recovery/snapshot_expiration.rs)
- `system-scenario:mv/manual-maintenance` · [definition](../system-test-runner/src/scenarios/mv_recovery/manual_maintenance.rs)
- `system-scenario:mv/manual-maintenance-failures` · [definition](../system-test-runner/src/scenarios/mv_recovery/manual_maintenance.rs)
- `system-scenario:mv/manual-maintenance-files` · [definition](../system-test-runner/src/scenarios/mv_recovery/manual_maintenance.rs)
- `system-scenario:mv/refresh-snapshot-expiration` · [definition](../system-test-runner/src/scenarios/mv_recovery/snapshot_expiration.rs)
- `system-scenario:mv/refresh-snapshot-expiration-disabled` · [definition](../system-test-runner/src/scenarios/mv_recovery/snapshot_expiration.rs)

### `mv.refresh`

Materialized view refresh strategies and incremental result maintenance

**SQL primary**

- `sql-case:iceberg-ivm/iceberg_backed_mv_aggregate_avg_min_max`
- `sql-case:iceberg-ivm/iceberg_backed_mv_merge_mor`
- `sql-case:iceberg-ivm/iceberg_backed_mv_projection_filter`
- `sql-case:iceberg-ivm/iceberg_backed_mv_projection_hidden_pk_delete`
- `sql-case:iceberg-ivm/iceberg_backed_mv_projection_partition_evolution_delete`
- `sql-case:iceberg-ivm/iceberg_backed_mv_refresh_strategy`
- `sql-case:iceberg-ivm/iceberg_ivm_a11_base_add_unrelated_column`
- `sql-case:iceberg-ivm/iceberg_ivm_a11_base_drop_add_same_name`
- `sql-case:iceberg-ivm/iceberg_ivm_a11_base_drop_referenced`
- `sql-case:iceberg-ivm/iceberg_ivm_a11_base_drop_unreferenced`
- `sql-case:iceberg-ivm/iceberg_ivm_a11_base_rename_referenced`
- `sql-case:iceberg-ivm/iceberg_ivm_a11_base_rename_unreferenced`
- `sql-case:iceberg-ivm/iceberg_ivm_a11_base_reorder_columns`
- `sql-case:iceberg-ivm/iceberg_ivm_a11_base_type_change_referenced`
- `sql-case:iceberg-ivm/iceberg_ivm_a11_base_uuid_changed`
- `sql-case:iceberg-ivm/iceberg_ivm_a11_complete_mapping_rebind`
- `sql-case:iceberg-ivm/iceberg_ivm_a11_full_rebuild_after_evolution`
- `sql-case:iceberg-ivm/iceberg_ivm_a11_target_field_id_mismatch`
- `sql-case:iceberg-ivm/iceberg_ivm_a1_large_delta_mixed`
- `sql-case:iceberg-ivm/iceberg_ivm_a1_update_only`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_a11_base_nullability_change_referenced`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_a11_base_rename_group_key`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_a11_base_rename_measure`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_base_partition_evolution`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_bool_and`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_bool_or`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_count_distinct_scope`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_count_only_delete_boundary`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_cross_join`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_cross_join_bag_delta`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_filter_join`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_min_max_bool`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_min_max_date`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_min_max_decimal128`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_min_max_delete_boundary`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_min_max_delete_non_boundary`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_min_max_float`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_min_max_insert_only`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_min_max_partitioned`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_min_max_string`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_min_max_timestamp`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_nested_join`
- `sql-case:iceberg-ivm/iceberg_ivm_aggregate_quoted_names`
- `sql-case:iceberg-ivm/iceberg_ivm_base_delete_row_lineage`
- `sql-case:iceberg-ivm/iceberg_ivm_branch_union_aggregate`
- `sql-case:iceberg-ivm/iceberg_ivm_content_apply_bag`
- `sql-case:iceberg-ivm/iceberg_ivm_cost_explain`
- `sql-case:iceberg-ivm/iceberg_ivm_delete_applicability`
- `sql-case:iceberg-ivm/iceberg_ivm_fan_in_aggregate_union`
- `sql-case:iceberg-ivm/iceberg_ivm_fan_in_aggregate_union_calibrated`
- `sql-case:iceberg-ivm/iceberg_ivm_full_after_repartition`
- `sql-case:iceberg-ivm/iceberg_ivm_join_a11_base_drop_referenced`
- `sql-case:iceberg-ivm/iceberg_ivm_join_a11_base_type_change_referenced`
- `sql-case:iceberg-ivm/iceberg_ivm_join_aggregate`
- `sql-case:iceberg-ivm/iceberg_ivm_join_aggregate_a11_base_rename_group_key`
- `sql-case:iceberg-ivm/iceberg_ivm_join_aggregate_a11_base_rename_join_key`
- `sql-case:iceberg-ivm/iceberg_ivm_join_aggregate_base_partition_evolution`
- `sql-case:iceberg-ivm/iceberg_ivm_join_aggregate_min_max`
- `sql-case:iceberg-ivm/iceberg_ivm_join_content_apply`
- `sql-case:iceberg-ivm/iceberg_ivm_join_full_refresh_runtime_filter`
- `sql-case:iceberg-ivm/iceberg_ivm_join_key_update_multiplicity`
- `sql-case:iceberg-ivm/iceberg_ivm_join_refresh_logical_plan`
- `sql-case:iceberg-ivm/iceberg_ivm_join_two_base_delta`
- `sql-case:iceberg-ivm/iceberg_ivm_noop_and_stale_refresh`
- `sql-case:iceberg-ivm/iceberg_ivm_optimize_replace_refresh`
- `sql-case:iceberg-ivm/iceberg_ivm_optimize_truncate_projection_refresh`
- `sql-case:iceberg-ivm/iceberg_ivm_partition_replace`
- `sql-case:iceberg-ivm/iceberg_ivm_partitioned_aggregate_day_transform`
- `sql-case:iceberg-ivm/iceberg_ivm_partitioned_join_aggregate_dim_move`
- `sql-case:iceberg-ivm/iceberg_ivm_projection_repartition`
- `sql-case:iceberg-ivm/iceberg_ivm_strategy_explain`
- `sql-case:iceberg-ivm/iceberg_ivm_union_of_aggregate_over_join`
- `sql-case:iceberg-ivm/iceberg_ivm_union_projection_filter`
- `sql-case:iceberg-ivm/iceberg_ivm_whole_file_delete_matches_row_delete`
- `sql-case:iceberg-ivm/iceberg_mv_aggregate_change_stream_apply`
- `sql-case:iceberg-ivm/iceberg_mv_demand_filter`
- `sql-case:iceberg-ivm/iceberg_mv_join_incremental_delete`
- `sql-case:iceberg-ivm/iceberg_rest_ivm_change_op_delta_source`
- `sql-case:iceberg-ivm/imv_aggregate_filter_join_logical`
- `sql-case:iceberg-ivm/imv_aggregate_logical_cutover`
- `sql-case:iceberg-ivm/imv_aggregate_nested_join_logical`
- `sql-case:iceberg-ivm/imv_join_aggregate_logical_cutover`
- `sql-case:iceberg-ivm/imv_projection_filter_cutover_basic`
- `sql-case:iceberg-ivm/imv_projection_filter_logical_cutover`
- `sql-case:iceberg-ivm/incremental_refresh_plan_shape`
- `sql-case:iceberg-ivm/mv_external_view_definition_reset`
- `sql-case:iceberg-ivm/mv_refresh_policy_rest`
- `sql-case:iceberg-ivm/rwm18_ivm_refresh_after_metadata_delete`
- `sql-case:iceberg-ivm/spark_rest_minio_v3_mv_refresh`
- `sql-case:mv-storage/mv_storage_contract_full_refresh`
- `sql-case:mv-storage/mv_view_rebound_refresh`

**System primary**

- `system-scenario:auth-g3/mv-refresh` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-refresh` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-sources` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g5/policies` · [definition](../system-test-runner/src/scenarios/auth_g5/policies.rs)
- `system-scenario:mv/concurrent-external-refresh` · [definition](../system-test-runner/src/scenarios/mv_recovery.rs)
- `system-scenario:mv/concurrent-refresh-auto-expiry` · [definition](../system-test-runner/src/scenarios/mv_recovery/snapshot_expiration.rs)
- `system-scenario:mv/content-late-landing` · [definition](../system-test-runner/src/scenarios/mv_recovery.rs)
- `system-scenario:mv/content-unknown-publication` · [definition](../system-test-runner/src/scenarios/mv_recovery.rs)
- `system-scenario:mv/external-refresh-and-cold-recovery` · [definition](../system-test-runner/src/scenarios/mv_recovery.rs)
- `system-scenario:mv/refresh-snapshot-expiration` · [definition](../system-test-runner/src/scenarios/mv_recovery/snapshot_expiration.rs)
- `system-scenario:mv/refresh-snapshot-expiration-disabled` · [definition](../system-test-runner/src/scenarios/mv_recovery/snapshot_expiration.rs)
- `system-scenario:mv/refresh-source-roundtrip` · [definition](../system-test-runner/src/scenarios/mv_recovery/refresh_source_roundtrip.rs)

**System secondary**

- `system-scenario:auth-g2/mv-transition` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-append` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:mv/manual-maintenance` · [definition](../system-test-runner/src/scenarios/mv_recovery/manual_maintenance.rs)
- `system-scenario:mv/manual-maintenance-failures` · [definition](../system-test-runner/src/scenarios/mv_recovery/manual_maintenance.rs)
- `system-scenario:mv/manual-maintenance-files` · [definition](../system-test-runner/src/scenarios/mv_recovery/manual_maintenance.rs)
- `system-scenario:oauth/rest-user-sessions` · [definition](../system-test-runner/src/scenarios/oauth/rest_user_sessions.rs)

### `mv.rewrite`

Query substitution using materialized views and rewrite eligibility

**SQL primary**

- `sql-case:mv-rewrite/iceberg_backed_mv_base_recreate_and_rewrite`
- `sql-case:mv-rewrite/mv_rewrite_aggregate_filter`
- `sql-case:mv-rewrite/mv_rewrite_count_rollup_empty`
- `sql-case:mv-rewrite/mv_rewrite_expr_agg`
- `sql-case:mv-rewrite/mv_rewrite_freshness`
- `sql-case:mv-rewrite/mv_rewrite_hit_basic`
- `sql-case:mv-rewrite/mv_rewrite_miss`
- `sql-case:mv-rewrite/mv_rewrite_or_residual`
- `sql-case:mv-rewrite/mv_rewrite_ordered_predicate`
- `sql-case:mv-rewrite/mv_rewrite_planning_robustness`
- `sql-case:mv-rewrite/mv_rewrite_range_containment`
- `sql-case:mv-rewrite/mv_rewrite_single_table_multi_mv`
- `sql-case:mv-rewrite/mv_rewrite_spj`
- `sql-case:mv-rewrite/mv_rewrite_switches`
- `sql-case:mv-rewrite/mv_rewrite_unordered_alias_expr`
- `sql-case:mv-rewrite/mv_view_version_blocks_rewrite`

**SQL secondary**

- `sql-case:mv-storage/mv_manual_maintenance`

**System primary**

- `system-scenario:auth-g4/policy-rewrite` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:mv/rewrite-final-target-binding` · [definition](../system-test-runner/src/scenarios/mv_recovery.rs)
- `system-scenario:mv/rewrite-index-external-changes` · [definition](../system-test-runner/src/scenarios/mv_recovery/reconciliation/external.rs)
- `system-scenario:mv/rewrite-index-partial-discovery` · [definition](../system-test-runner/src/scenarios/mv_recovery/reconciliation/partial.rs)
- `system-scenario:mv/rewrite-index-restart-and-shutdown` · [definition](../system-test-runner/src/scenarios/mv_recovery/reconciliation/restart.rs)
- `system-scenario:mv/rewrite-pinned-projection` · [definition](../system-test-runner/src/scenarios/mv_recovery.rs)

**System secondary**

- `system-scenario:auth-g2/mv-transition` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g3/mv-read` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-nested` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)

### `mv.storage`

Materialized view storage identities, layout, and result read contracts

**SQL primary**

- `sql-case:mv-storage/iceberg_ivm_aggregate_target`
- `sql-case:mv-storage/iceberg_ivm_partitioned_aggregate_target`
- `sql-case:mv-storage/iceberg_ivm_target_visibility_and_drop`
- `sql-case:mv-storage/iceberg_rest_mv_target_catalog`
- `sql-case:mv-storage/mv_actual_storage_mapping`
- `sql-case:mv-storage/mv_backing_table_physical_purge`
- `sql-case:mv-storage/mv_hidden_equality_key_visibility`
- `sql-case:mv-storage/mv_partition_affinity`
- `sql-case:mv-storage/mv_private_state_layout_transition`
- `sql-case:mv-storage/mv_public_view_read_receipts`
- `sql-case:mv-storage/mv_storage_contract_configuration_only`
- `sql-case:mv-storage/mv_storage_contract_create_location`
- `sql-case:mv-storage/mv_storage_contract_empty_and_avg`
- `sql-case:mv-storage/mv_storage_contract_inline_documents`
- `sql-case:mv-storage/mv_storage_contract_repeated_source`
- `sql-case:mv-storage/mv_storage_contract_result_rows`
- `sql-case:mv-storage/mv_storage_contract_slot_change`
- `sql-case:mv-storage/mv_storage_contract_spine`
- `sql-case:mv-storage/novarocks_mv_recursive_schema`
- `sql-case:mv-storage/novarocks_mv_visible_content_encodings`
- `sql-case:mv-storage/novarocks_rest_minio_mv_table_read_by_spark`
- `sql-case:mv-storage/spark_rest_minio_v3_mv_direct_read`
- `sql-case:mv-storage/trino_mv_column_names`

**SQL secondary**

- `sql-case:mv-storage/mv_manual_maintenance`

**System primary**

- `system-scenario:auth-g3/mv-read` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-append` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:connector/role-local-rest-mv` · [definition](../system-test-runner/src/scenarios/role_local_rest_mv.rs)
- `system-scenario:mv/document-consistent-read` · [definition](../system-test-runner/src/scenarios/mv_uea7_documents.rs)
- `system-scenario:mv/document-expiry-channel` · [definition](../system-test-runner/src/scenarios/mv_uea7_documents.rs)
- `system-scenario:mv/document-keyed-writes` · [definition](../system-test-runner/src/scenarios/mv_uea7_documents.rs)
- `system-scenario:mv/manual-maintenance` · [definition](../system-test-runner/src/scenarios/mv_recovery/manual_maintenance.rs)
- `system-scenario:mv/manual-maintenance-failures` · [definition](../system-test-runner/src/scenarios/mv_recovery/manual_maintenance.rs)
- `system-scenario:mv/manual-maintenance-files` · [definition](../system-test-runner/src/scenarios/mv_recovery/manual_maintenance.rs)
- `system-scenario:mv/storage-contract` · [definition](../system-test-runner/src/scenarios/mv_uea7_storage.rs)

**System secondary**

- `system-scenario:auth-g3/mv-maintenance` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-nested` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:mv/concurrent-refresh-auto-expiry` · [definition](../system-test-runner/src/scenarios/mv_recovery/snapshot_expiration.rs)
- `system-scenario:mv/refresh-snapshot-expiration` · [definition](../system-test-runner/src/scenarios/mv_recovery/snapshot_expiration.rs)
- `system-scenario:mv/refresh-snapshot-expiration-disabled` · [definition](../system-test-runner/src/scenarios/mv_recovery/snapshot_expiration.rs)

### `mysql`

MySQL connector compatibility, remote reads, and write effects

**SQL primary**

- `sql-case:mysql/cross_catalog`
- `sql-case:mysql/current_reads`
- `sql-case:mysql/ddl`
- `sql-case:mysql/decimal_filter`
- `sql-case:mysql/decimal_mapping`
- `sql-case:mysql/decimal_rounding`
- `sql-case:mysql/direct_dml`
- `sql-case:mysql/keyed_changes`
- `sql-case:mysql/merge_actions`
- `sql-case:mysql/metadata_mapping`
- `sql-case:mysql/metadata_names`
- `sql-case:mysql/metadata_zero`
- `sql-case:mysql/native_sql`
- `sql-case:mysql/orders`
- `sql-case:mysql/pushdown`
- `sql-case:mysql/receipt`
- `sql-case:mysql/source_types`
- `sql-case:mysql/staged_writes`
- `sql-case:mysql/time_filter`
- `sql-case:mysql/time_projection`
- `sql-case:mysql/zero_date`
- `sql-case:mysql/zero_filter`

**System primary**

- `system-scenario:mysql/credentials-8-off` · [definition](../system-test-runner/src/scenarios/mysql_writes.rs)
- `system-scenario:mysql/credentials-8-on` · [definition](../system-test-runner/src/scenarios/mysql_writes.rs)
- `system-scenario:mysql/credentials-9-off` · [definition](../system-test-runner/src/scenarios/mysql_writes.rs)
- `system-scenario:mysql/credentials-9-on` · [definition](../system-test-runner/src/scenarios/mysql_writes.rs)
- `system-scenario:mysql/dml-8-off` · [definition](../system-test-runner/src/scenarios/mysql_writes.rs)
- `system-scenario:mysql/dml-8-on` · [definition](../system-test-runner/src/scenarios/mysql_writes.rs)
- `system-scenario:mysql/dml-9-off` · [definition](../system-test-runner/src/scenarios/mysql_writes.rs)
- `system-scenario:mysql/dml-9-on` · [definition](../system-test-runner/src/scenarios/mysql_writes.rs)
- `system-scenario:mysql/metadata-8` · [definition](../system-test-runner/src/scenarios/mysql_metadata.rs)
- `system-scenario:mysql/metadata-9` · [definition](../system-test-runner/src/scenarios/mysql_metadata.rs)
- `system-scenario:mysql/reads-8` · [definition](../system-test-runner/src/scenarios/mysql_reads.rs)
- `system-scenario:mysql/reads-9` · [definition](../system-test-runner/src/scenarios/mysql_reads.rs)
- `system-scenario:mysql/writes-8-off` · [definition](../system-test-runner/src/scenarios/mysql_writes.rs)
- `system-scenario:mysql/writes-8-on` · [definition](../system-test-runner/src/scenarios/mysql_writes.rs)
- `system-scenario:mysql/writes-9-off` · [definition](../system-test-runner/src/scenarios/mysql_writes.rs)
- `system-scenario:mysql/writes-9-on` · [definition](../system-test-runner/src/scenarios/mysql_writes.rs)

### `object-storage`

Object-store access and object read, write, and delete behavior

**SQL primary**

- `sql-case:iceberg-rest-object-store/object_store_read_write_delete`

**System primary**

- `system-scenario:connector/access-domain-cache-isolation` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:connector/aws-storage-identity` · [definition](../system-test-runner/src/scenarios/aws_storage.rs)
- `system-scenario:connector/hive-file-discovery` · [definition](../system-test-runner/src/scenarios/hive_file_discovery.rs)
- `system-scenario:connector/hive-parquet-pruning` · [definition](../system-test-runner/src/scenarios/hive_parquet_pruning.rs)
- `system-scenario:connector/hive-storage-roles` · [definition](../system-test-runner/src/scenarios/hive_storage_roles.rs)
- `system-scenario:connector/managed-output-storage-conformance` · [definition](../system-test-runner/src/scenarios/managed_output_storage.rs)
- `system-scenario:connector/static-credential-generation` · [definition](../system-test-runner/src/scenarios/connector.rs)

**System secondary**

- `system-scenario:connector/hive-cache-flush` · [definition](../system-test-runner/src/scenarios/hive_cache_flush.rs)
- `system-scenario:connector/hive-dynamic-open` · [definition](../system-test-runner/src/scenarios/hive_dynamic_open.rs)
- `system-scenario:connector/hive-hidden-access` · [definition](../system-test-runner/src/scenarios/hive_hidden_access.rs)
- `system-scenario:connector/hive-hms-cache` · [definition](../system-test-runner/src/scenarios/hive_hms_cache.rs)
- `system-scenario:connector/hive-metadata-queries` · [definition](../system-test-runner/src/scenarios/hive_metadata_queries.rs)
- `system-scenario:connector/hive-nested-projection` · [definition](../system-test-runner/src/scenarios/hive_nested_projection.rs)
- `system-scenario:connector/hive-parquet-scan` · [definition](../system-test-runner/src/scenarios/hive_parquet_scan.rs)
- `system-scenario:connector/hive-partition-access` · [definition](../system-test-runner/src/scenarios/hive_partition_access.rs)
- `system-scenario:connector/hive-partition-projection` · [definition](../system-test-runner/src/scenarios/hive_partition_projection.rs)
- `system-scenario:connector/hive-partition-requests` · [definition](../system-test-runner/src/scenarios/hive_partition_requests.rs)
- `system-scenario:connector/hive-split-pressure` · [definition](../system-test-runner/src/scenarios/hive_split_pressure.rs)
- `system-scenario:connector/hive-temporal-files` · [definition](../system-test-runner/src/scenarios/hive_temporal_files.rs)
- `system-scenario:connector/iceberg-file-generation` · [definition](../system-test-runner/src/scenarios/iceberg_file_generation.rs)
- `system-scenario:oauth/table-storage-credentials` · [definition](../system-test-runner/src/scenarios/oauth/table_storage.rs)

### `optimizer.aggregate`

Aggregate rewrites, stage splitting, and placement in optimized plans

**SQL primary**

- `sql-case:hive/hive_metadata_aggregates`
- `sql-case:optimizer/aggregate_filter_left_outer_join`
- `sql-case:optimizer/aggregate_pushdown_count_star_rejected`
- `sql-case:optimizer/aggregate_pushdown_disabled`
- `sql-case:optimizer/aggregate_pushdown_inner_join`
- `sql-case:optimizer/aggregate_pushdown_left_outer_preserved`
- `sql-case:optimizer/oq1a_aggregate_output_pruning`
- `sql-case:optimizer/split_aggregate_disabled`
- `sql-case:optimizer/split_aggregate_grouped`
- `sql-case:optimizer/split_aggregate_scalar`
- `sql-case:optimizer/union_distinct_to_aggregate_dist`

**System primary**

- `system-scenario:connector/hive-metadata-queries` · [definition](../system-test-runner/src/scenarios/hive_metadata_queries.rs)

### `optimizer.column-pruning`

Column demand and output layout through optimized relational plans

**SQL primary**

- `sql-case:optimizer/oq1c_cte_receive_column_remap`
- `sql-case:optimizer/oq1w_window_pruning`
- `sql-case:optimizer/p8_boundary_schema_explain`

**System secondary**

- `system-scenario:connector/hive-nested-projection` · [definition](../system-test-runner/src/scenarios/hive_nested_projection.rs)

### `optimizer.distribution`

Distribution choices, reuse, and broadcast admission in optimized plans

**SQL primary**

- `sql-case:optimizer/broadcast_grounded_build_dist`
- `sql-case:optimizer/broadcast_risk_backend_count_flip`
- `sql-case:optimizer/broadcast_risk_fallback_large_build_rejected`
- `sql-case:optimizer/broadcast_risk_fallback_large_build_rejected_dist`
- `sql-case:optimizer/broadcast_risk_narrow_build_medium_rows_kept`
- `sql-case:optimizer/broadcast_risk_narrow_build_medium_rows_kept_dist`
- `sql-case:optimizer/broadcast_risk_scale_invariance`
- `sql-case:optimizer/broadcast_risk_single_node`
- `sql-case:optimizer/broadcast_risk_small_build_kept`
- `sql-case:optimizer/broadcast_risk_small_build_kept_dist`
- `sql-case:optimizer/broadcast_risk_zero_stats`
- `sql-case:optimizer/broadcast_risk_zero_stats_dist`
- `sql-case:optimizer/distribution_join_broadcast_gate`
- `sql-case:optimizer/distribution_join_downstream_reuse`
- `sql-case:optimizer/distribution_join_shuffle_reuse`
- `sql-case:optimizer/downstream_partition_reporting_dist`
- `sql-case:optimizer/g3_broadcast_join_output_inherits_left_hash`
- `sql-case:optimizer/g3_broadcast_right_outer_does_not_inherit`
- `sql-case:optimizer/g3_passthrough_chain_output_inherits_child`
- `sql-case:optimizer/g4_hash_distribution_source`
- `sql-case:optimizer/g7_equivalence_inner_join`
- `sql-case:optimizer/g7_equivalence_outer_join_guard`
- `sql-case:optimizer/join_distribution_policy_dist`
- `sql-case:optimizer/join_equivalent_partition_reuse_dist`
- `sql-case:optimizer/join_multi_key_partition_order_dist`
- `sql-case:optimizer/materialized_output_layout_dist`

**SQL secondary**

- `sql-case:session/join_distribution_session_properties`

**System secondary**

- `system-scenario:subquery/correlated-membership` · [definition](../system-test-runner/src/scenarios/correlated_membership.rs)

### `optimizer.expression`

Scalar simplification, constant folding, and expression sharing

**SQL primary**

- `sql-case:optimizer/constant_folding`
- `sql-case:optimizer/cse_agg`
- `sql-case:optimizer/cse_filter`
- `sql-case:optimizer/cse_join`
- `sql-case:optimizer/cse_projection`
- `sql-case:optimizer/strict_equivalence_facts`
- `sql-case:optimizer/trino_numeric_operator_folding`

**SQL secondary**

- `sql-case:tpc-h/lineitem_calendar_pruning`

### `optimizer.plan`

Plan inspection and general optimizer decisions visible in the plan

**SQL primary**

- `sql-case:optimizer/analyze_header_present`
- `sql-case:optimizer/baseline_inner_join`
- `sql-case:optimizer/column_id_binding_repeat_using`
- `sql-case:optimizer/cost_model_explain`
- `sql-case:optimizer/cross_join_elimination_dist`
- `sql-case:optimizer/disable_join_commutativity`
- `sql-case:optimizer/explain_analyze_actuals`
- `sql-case:optimizer/explain_logical`
- `sql-case:optimizer/join_projection_reordering_dist`
- `sql-case:optimizer/join_reordering_dist`
- `sql-case:optimizer/planning_estimates_dist`
- `sql-case:optimizer/union_distinct_to_aggregate`
- `sql-case:optimizer/window_ordering_reuses_child_sort`

**SQL secondary**

- `sql-case:optimizer/optimizer_rule_stats_dist`

**System primary**

- `system-scenario:connector/hive-scan-statistics` · [definition](../system-test-runner/src/scenarios/hive_scan_statistics.rs)

**System secondary**

- `system-scenario:connector/hive-metadata-queries` · [definition](../system-test-runner/src/scenarios/hive_metadata_queries.rs)
- `system-scenario:web-ui/execution-diagnostics` · [definition](../system-test-runner/src/scenarios/web_ui/execution_diagnostics.rs)

### `optimizer.predicate`

Predicate derivation, movement, and pushdown in optimized plans

**SQL primary**

- `sql-case:hive/hive_partition_constraints`
- `sql-case:optimizer/derive_join_not_null_anti`
- `sql-case:optimizer/derive_join_not_null_disabled`
- `sql-case:optimizer/derive_join_not_null_inner`
- `sql-case:optimizer/derive_join_not_null_leftsemi`
- `sql-case:optimizer/join_residual_effects`
- `sql-case:optimizer/outer_join_filter_order`
- `sql-case:optimizer/predicate_pushdown_scan_disabled_dist`
- `sql-case:optimizer/predicate_relation_demand`
- `sql-case:optimizer/residual_lowest_cover_join`
- `sql-case:optimizer/residual_move_around_disabled`
- `sql-case:optimizer/residual_or_side_filter_inner`
- `sql-case:optimizer/residual_outer_join_guard`
- `sql-case:optimizer/residual_range_envelope_inner`
- `sql-case:optimizer/residual_semi_anti_guard`

**System primary**

- `system-scenario:connector/hive-partition-requests` · [definition](../system-test-runner/src/scenarios/hive_partition_requests.rs)

**System secondary**

- `system-scenario:connector/hive-metadata-queries` · [definition](../system-test-runner/src/scenarios/hive_metadata_queries.rs)
- `system-scenario:connector/hive-parquet-pruning` · [definition](../system-test-runner/src/scenarios/hive_parquet_pruning.rs)
- `system-scenario:connector/hive-partition-projection` · [definition](../system-test-runner/src/scenarios/hive_partition_projection.rs)
- `system-scenario:connector/hive-scan-statistics` · [definition](../system-test-runner/src/scenarios/hive_scan_statistics.rs)

### `optimizer.subquery`

Subquery decorrelation and equivalent relational rewrites

**SQL primary**

- `sql-case:optimizer/subquery_alias_fold`
- `sql-case:optimizer/subquery_exists_to_join`
- `sql-case:optimizer/subquery_in_to_join`
- `sql-case:optimizer/subquery_scalar_to_window`
- `sql-case:optimizer/subquery_scalar_to_window_rejected`

**SQL secondary**

- `sql-case:tpc-h/q17`
- `sql-case:tpc-h/q2`

### `optimizer.topn`

Top-N, ranking, and ordering rewrites in optimized plans

**SQL primary**

- `sql-case:optimizer/push_topn_through_outer_join`
- `sql-case:optimizer/pushdown_topn_to_preagg`
- `sql-case:optimizer/ranking_window_topn`
- `sql-case:optimizer/ranking_window_topn_rejected`
- `sql-case:optimizer/topn_compactness_join_aggregate_setop`
- `sql-case:optimizer/topn_compactness_merge`
- `sql-case:optimizer/topn_compactness_scan_project`
- `sql-case:optimizer/topn_compactness_sort_elision`

### `paimon`

Paimon catalog admission and query behavior

**SQL primary**

- `sql-case:paimon/append_and_types`
- `sql-case:paimon/append_pushdown`
- `sql-case:paimon/deduplicate_current_snapshot`
- `sql-case:paimon/filter_limit`
- `sql-case:paimon/history`
- `sql-case:paimon/iceberg_paimon_read`
- `sql-case:paimon/schema_evolution`
- `sql-case:paimon/unsupported_capabilities`

**System primary**

- `system-scenario:connector/iceberg-paimon-read` · [definition](../system-test-runner/src/scenarios/paimon.rs)
- `system-scenario:connector/paimon-cancel-and-budget` · [definition](../system-test-runner/src/scenarios/paimon.rs)
- `system-scenario:connector/paimon-catalog-discovery` · [definition](../system-test-runner/src/scenarios/paimon.rs)
- `system-scenario:connector/paimon-hms` · [definition](../system-test-runner/src/scenarios/paimon/hms.rs)
- `system-scenario:connector/paimon-merge-filter-correctness` · [definition](../system-test-runner/src/scenarios/paimon.rs)
- `system-scenario:connector/paimon-pushdown` · [definition](../system-test-runner/src/scenarios/paimon/pushdown.rs)
- `system-scenario:connector/paimon-read-data` · [definition](../system-test-runner/src/scenarios/paimon.rs)
- `system-scenario:connector/paimon-read-faults` · [definition](../system-test-runner/src/scenarios/paimon/read_faults.rs)
- `system-scenario:connector/paimon-snapshot-and-schema` · [definition](../system-test-runner/src/scenarios/paimon.rs)
- `system-scenario:connector/paimon-system-tables` · [definition](../system-test-runner/src/scenarios/paimon/system_tables.rs)
- `system-scenario:connector/paimon-unsupported-and-binding` · [definition](../system-test-runner/src/scenarios/paimon.rs)

### `plan.capacity`

Admission limits for compiled plan packages and constant payloads

**System primary**

- `system-scenario:task-creation/default-optional-fold` · [definition](../system-test-runner/src/scenarios/task_creation_constant_capacity.rs)
- `system-scenario:task-creation/default-static-values` · [definition](../system-test-runner/src/scenarios/task_creation_constant_capacity.rs)
- `system-scenario:task-creation/header-only-response-boundary` · [definition](../system-test-runner/src/scenarios/task_creation_constant_capacity.rs)
- `system-scenario:task-creation/large-static-values` · [definition](../system-test-runner/src/scenarios/task_creation_constant_capacity.rs)
- `system-scenario:task-creation/oversize-fragment-refusal` · [definition](../system-test-runner/src/scenarios/task_creation_constant_capacity.rs)

### `projection`

Output expression binding, naming, and row projection

**SQL primary**

- `sql-case:project/deep_expression_results`
- `sql-case:project/output_alias_scope`
- `sql-case:project/project_arithmetic_cast`
- `sql-case:project/project_projection_and_limit_counts`
- `sql-case:project/trino_output_column_naming`

**SQL secondary**

- `sql-case:complex-type/row_projection`

**System primary**

- `system-scenario:projection/row-expansion` · [definition](../system-test-runner/src/scenarios/row_projection.rs)

**System secondary**

- `system-scenario:auth-g4/policy-errors` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-read` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)

### `query.admission`

Query concurrency, capacity, and Work admission

**SQL primary**

- `sql-case:session/required_workers`

**System primary**

- `system-scenario:auth-g1/query-identity` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:query-concurrency/16-64-256-governance` · [definition](../system-test-runner/src/scenarios/query_concurrency.rs)
- `system-scenario:query-concurrency/257-admitted-statements` · [definition](../system-test-runner/src/scenarios/query_concurrency.rs)
- `system-scenario:query-concurrency/file-resource-groups` · [definition](../system-test-runner/src/scenarios/query_concurrency/file_resource_groups.rs)
- `system-scenario:query-concurrency/full-queue-management` · [definition](../system-test-runner/src/scenarios/query_concurrency.rs)
- `system-scenario:query-concurrency/resource-group-memory` · [definition](../system-test-runner/src/scenarios/query_concurrency/resource_group_memory.rs)
- `system-scenario:query-concurrency/resource-group-quotas` · [definition](../system-test-runner/src/scenarios/query_concurrency/resource_group_quotas.rs)
- `system-scenario:query-concurrency/success-before-release-ack` · [definition](../system-test-runner/src/scenarios/query_concurrency/success_before_release.rs)
- `system-scenario:query-concurrency/terminal-releases-slot` · [definition](../system-test-runner/src/scenarios/query_concurrency.rs)
- `system-scenario:query-concurrency/warehouse-admission` · [definition](../system-test-runner/src/scenarios/query_concurrency.rs)

**System secondary**

- `system-scenario:auth-10/ldap-group-access` · [definition](../system-test-runner/src/scenarios/auth_sources.rs)
- `system-scenario:auth-g2/query-visibility` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:membership/required-workers` · [definition](../system-test-runner/src/scenarios/worker_membership/required_workers.rs)
- `system-scenario:web-ui/query-management` · [definition](../system-test-runner/src/scenarios/web_ui/query_management.rs)

### `query.cancel`

Query cancellation and cleanup of canceled execution

**SQL primary**

- `sql-case:query-lifecycle/task-cancel-query`

**System primary**

- `system-scenario:auth-g2/query-visibility` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:connector/distributed-reader-cancel` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:connector/distributed-reader-kill-connection` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:query-cancel/client-abandonment` · [definition](../system-test-runner/src/scenarios/query_lifecycle.rs)
- `system-scenario:query-cancel/held-iceberg-read` · [definition](../system-test-runner/src/scenarios/catalog_planning.rs)
- `system-scenario:query-cancel/held-scan-producer` · [definition](../system-test-runner/src/scenarios/scan_readiness.rs)
- `system-scenario:query-cancel/unreachable-peer-local-exit` · [definition](../system-test-runner/src/scenarios/query_lifecycle/unreachable_peer.rs)
- `system-scenario:result-delivery/unread-body-cancel` · [definition](../system-test-runner/src/scenarios/result_delivery_closing.rs)
- `system-scenario:trino-protocol/delete-cancels` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)
- `system-scenario:trino-protocol/query-observation-and-kill` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)

**System secondary**

- `system-scenario:catalog-publication/late-commit-observation` · [definition](../system-test-runner/src/scenarios/catalog_publication.rs)
- `system-scenario:catalog/sdk-listing-cancellation` · [definition](../system-test-runner/src/scenarios/listing.rs)
- `system-scenario:connector/hive-incremental-splits` · [definition](../system-test-runner/src/scenarios/hive_incremental_splits.rs)
- `system-scenario:connector/paimon-cancel-and-budget` · [definition](../system-test-runner/src/scenarios/paimon.rs)
- `system-scenario:exchange/merging-cancel` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-cancel-held-head` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:join/nearest-distributed` · [definition](../system-test-runner/src/scenarios/nearest_join.rs)
- `system-scenario:projection/row-expansion` · [definition](../system-test-runner/src/scenarios/row_projection.rs)
- `system-scenario:query-concurrency/file-resource-groups` · [definition](../system-test-runner/src/scenarios/query_concurrency/file_resource_groups.rs)
- `system-scenario:query-concurrency/resource-group-memory` · [definition](../system-test-runner/src/scenarios/query_concurrency/resource_group_memory.rs)
- `system-scenario:query-concurrency/terminal-releases-slot` · [definition](../system-test-runner/src/scenarios/query_concurrency.rs)
- `system-scenario:task-execution/cte-retained-cancel` · [definition](../system-test-runner/src/scenarios/exchange_flow_cte_retained.rs)
- `system-scenario:web-ui/query-management` · [definition](../system-test-runner/src/scenarios/web_ui/query_management.rs)

### `query.memory`

Runtime query memory attribution and retention

**SQL primary**

- `sql-case:session/query_memory_per_node`

**System primary**

- `system-scenario:execution-failure/cluster-memory-limits` · [definition](../system-test-runner/src/scenarios/execution_failure/cluster_memory_limits.rs)
- `system-scenario:execution-failure/cluster-memory-pressure` · [definition](../system-test-runner/src/scenarios/execution_failure/cluster_memory_pressure.rs)
- `system-scenario:execution-failure/heterogeneous-query-memory-limits-per-node` · [definition](../system-test-runner/src/scenarios/execution_failure/heterogeneous.rs)
- `system-scenario:execution-failure/pool-arbitration` · [definition](../system-test-runner/src/scenarios/execution_failure/pool_arbitration.rs)
- `system-scenario:execution-failure/pool-drain` · [definition](../system-test-runner/src/scenarios/execution_failure/pool_drain.rs)
- `system-scenario:execution-failure/process-memory` · [definition](../system-test-runner/src/scenarios/execution_failure/process_memory.rs)
- `system-scenario:memory-attribution/observation-families` · [definition](../system-test-runner/src/scenarios/memory_attribution.rs)
- `system-scenario:query-memory/ordered-segments` · [definition](../system-test-runner/src/scenarios/ordered_memory.rs)
- `system-scenario:task-creation/creation-payload-lifetime` · [definition](../system-test-runner/src/scenarios/task_creation.rs)
- `system-scenario:task-execution/cte-retained-query-limit` · [definition](../system-test-runner/src/scenarios/exchange_flow_cte_retained.rs)

**System secondary**

- `system-scenario:catalog-planning/worker-memory-refusal-and-recovery` · [definition](../system-test-runner/src/scenarios/catalog_planning.rs)
- `system-scenario:exchange/merging-query-limit` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:exchange/merging-restricted-input` · [definition](../system-test-runner/src/scenarios/exchange_flow.rs)
- `system-scenario:execution-failure/window-retention` · [definition](../system-test-runner/src/scenarios/execution_failure/window.rs)
- `system-scenario:query-concurrency/resource-group-memory` · [definition](../system-test-runner/src/scenarios/query_concurrency/resource_group_memory.rs)
- `system-scenario:rpc-ingress/concurrent-frame-receive` · [definition](../system-test-runner/src/scenarios/rpc_ingress/receive.rs)

### `query.recovery`

Query recovery or explicit failure after execution participants exit

**SQL primary**

- `sql-case:query-lifecycle/fragment-execution-failure`
- `sql-case:query-lifecycle/query-control-be-restart`

**System primary**

- `system-scenario:execution-failure/after-visible-row` · [definition](../system-test-runner/src/scenarios/execution_failure_streaming.rs)
- `system-scenario:execution-failure/before-schema` · [definition](../system-test-runner/src/scenarios/execution_failure_streaming.rs)
- `system-scenario:execution-failure/representation-recovery-policy` · [definition](../system-test-runner/src/scenarios/execution_failure_representation.rs)
- `system-scenario:execution-failure/resource-recovery-policy` · [definition](../system-test-runner/src/scenarios/execution_failure.rs)
- `system-scenario:membership/pre-ready-dml-no-recovery` · [definition](../system-test-runner/src/scenarios/worker_membership.rs)
- `system-scenario:membership/pre-ready-read-worker-replaced` · [definition](../system-test-runner/src/scenarios/worker_membership.rs)
- `system-scenario:query-recovery/no-effect-read-after-worker-exit` · [definition](../system-test-runner/src/scenarios/query_lifecycle.rs)
- `system-scenario:query-recovery/write-after-worker-exit` · [definition](../system-test-runner/src/scenarios/write_after_worker_exit.rs)

**System secondary**

- `system-scenario:execution-failure/last-driver-failure-group-stop` · [definition](../system-test-runner/src/scenarios/execution_failure.rs)
- `system-scenario:execution-failure/node-execution-owner-panic-held-prepared-isolation` · [definition](../system-test-runner/src/scenarios/execution_failure_prepared.rs)
- `system-scenario:execution-failure/node-execution-owner-panic-isolation` · [definition](../system-test-runner/src/scenarios/execution_failure_prepared.rs)
- `system-scenario:execution-failure/pool-arbitration` · [definition](../system-test-runner/src/scenarios/execution_failure/pool_arbitration.rs)
- `system-scenario:execution-failure/process-memory` · [definition](../system-test-runner/src/scenarios/execution_failure/process_memory.rs)
- `system-scenario:result-delivery/root-data-outage-recovers` · [definition](../system-test-runner/src/scenarios/query_lifecycle/root_data_outage.rs)
- `system-scenario:work-termination/fe-root-panic` · [definition](../system-test-runner/src/scenarios/work_termination.rs)
- `system-scenario:work-termination/worker-control-panic` · [definition](../system-test-runner/src/scenarios/work_termination.rs)

### `query.result`

Query result layout, delivery, replay, and retention

**System primary**

- `system-scenario:query-output/deep-wide-types` · [definition](../system-test-runner/src/scenarios/query_output.rs)
- `system-scenario:query-output/typed-layout` · [definition](../system-test-runner/src/scenarios/query_output.rs)
- `system-scenario:result-delivery/concurrent-results-drain` · [definition](../system-test-runner/src/scenarios/result_delivery_concurrency.rs)
- `system-scenario:result-delivery/held-response-late-ack` · [definition](../system-test-runner/src/scenarios/result_delivery_held_late_ack.rs)
- `system-scenario:result-delivery/installed-root-replay-final-ack-interference` · [definition](../system-test-runner/src/scenarios/result_delivery_trino_retention.rs)
- `system-scenario:result-delivery/installed-root-zero-ack-normal-wire` · [definition](../system-test-runner/src/scenarios/result_delivery_trino_retention.rs)
- `system-scenario:result-delivery/interrupted-large-body-replay` · [definition](../system-test-runner/src/scenarios/result_delivery_closing.rs)
- `system-scenario:result-delivery/large-row-cross-segment` · [definition](../system-test-runner/src/scenarios/result_delivery_trino_rows.rs)
- `system-scenario:result-delivery/many-small-rows-cross-segment` · [definition](../system-test-runner/src/scenarios/result_delivery_trino_rows.rs)
- `system-scenario:result-delivery/minimum-new-row-normal-wire` · [definition](../system-test-runner/src/scenarios/result_delivery_trino_retention.rs)
- `system-scenario:result-delivery/one-byte-continuation-normal-wire` · [definition](../system-test-runner/src/scenarios/result_delivery_trino_retention.rs)
- `system-scenario:result-delivery/producer-exit-node-execution-retention` · [definition](../system-test-runner/src/scenarios/result_delivery_trino_retention.rs)
- `system-scenario:result-delivery/producer-wait-query-deadline-separation` · [definition](../system-test-runner/src/scenarios/result_delivery_deadline.rs)
- `system-scenario:result-delivery/root-data-outage-recovers` · [definition](../system-test-runner/src/scenarios/query_lifecycle/root_data_outage.rs)
- `system-scenario:result-delivery/root-read-profile-kind-refusal` · [definition](../system-test-runner/src/scenarios/result_delivery.rs)
- `system-scenario:result-delivery/root-reply-kind-refusal` · [definition](../system-test-runner/src/scenarios/result_delivery_root_reply.rs)
- `system-scenario:result-delivery/root-reply-prefix-only-refusal` · [definition](../system-test-runner/src/scenarios/result_delivery_root_reply.rs)
- `system-scenario:result-delivery/root-reply-profile-refusal` · [definition](../system-test-runner/src/scenarios/result_delivery_root_reply.rs)
- `system-scenario:result-delivery/root-reply-valid-row-prefix-suffix-refusal` · [definition](../system-test-runner/src/scenarios/result_delivery_root_reply.rs)
- `system-scenario:result-delivery/slow-client-progress` · [definition](../system-test-runner/src/scenarios/result_delivery_progress.rs)
- `system-scenario:result-delivery/small-window-ack-progress` · [definition](../system-test-runner/src/scenarios/result_delivery_progress.rs)
- `system-scenario:result-delivery/unread-client-progress` · [definition](../system-test-runner/src/scenarios/result_delivery_progress.rs)

**System secondary**

- `system-scenario:connector/hive-cache-flush` · [definition](../system-test-runner/src/scenarios/hive_cache_flush.rs)
- `system-scenario:connector/hive-dynamic-open` · [definition](../system-test-runner/src/scenarios/hive_dynamic_open.rs)
- `system-scenario:connector/hive-file-discovery` · [definition](../system-test-runner/src/scenarios/hive_file_discovery.rs)
- `system-scenario:connector/hive-hidden-access` · [definition](../system-test-runner/src/scenarios/hive_hidden_access.rs)
- `system-scenario:connector/hive-hms-cache` · [definition](../system-test-runner/src/scenarios/hive_hms_cache.rs)
- `system-scenario:connector/hive-metadata-queries` · [definition](../system-test-runner/src/scenarios/hive_metadata_queries.rs)
- `system-scenario:connector/hive-partition-access` · [definition](../system-test-runner/src/scenarios/hive_partition_access.rs)
- `system-scenario:connector/hive-partition-projection` · [definition](../system-test-runner/src/scenarios/hive_partition_projection.rs)
- `system-scenario:connector/hive-partition-requests` · [definition](../system-test-runner/src/scenarios/hive_partition_requests.rs)
- `system-scenario:connector/hive-scan-statistics` · [definition](../system-test-runner/src/scenarios/hive_scan_statistics.rs)
- `system-scenario:connector/hive-split-pressure` · [definition](../system-test-runner/src/scenarios/hive_split_pressure.rs)
- `system-scenario:query-concurrency/resource-group-memory` · [definition](../system-test-runner/src/scenarios/query_concurrency/resource_group_memory.rs)
- `system-scenario:query-concurrency/resource-group-quotas` · [definition](../system-test-runner/src/scenarios/query_concurrency/resource_group_quotas.rs)

### `query.timeout`

Query deadlines, timeout reporting, and cleanup

**SQL primary**

- `sql-case:query-lifecycle/planning-timeout`
- `sql-case:query-lifecycle/profile-timeout-cleanup`
- `sql-case:query-lifecycle/timeout-cleanup`

**System primary**

- `system-scenario:query-timeout/statement-deadline` · [definition](../system-test-runner/src/scenarios/query_lifecycle.rs)
- `system-scenario:result-delivery/original-query-deadline-cancels-producer-wait` · [definition](../system-test-runner/src/scenarios/result_delivery_deadline.rs)

**System secondary**

- `system-scenario:work-termination/worker-shutdown-pending-cleanup` · [definition](../system-test-runner/src/scenarios/work_termination.rs)

### `role.configuration`

Native role settings, directories, and startup readiness

**System primary**

- `system-scenario:auth-g2/rule-lifecycle` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-errors` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g5/errors` · [definition](../system-test-runner/src/scenarios/auth_g5/errors.rs)
- `system-scenario:auth-g5/remote-auth` · [definition](../system-test-runner/src/scenarios/auth_g5/remote_auth.rs)
- `system-scenario:deployment/example-role-directories` · [definition](../system-test-runner/src/scenarios/example_role_directories.rs)
- `system-scenario:deployment/role-directories-trino-484` · [definition](../system-test-runner/src/scenarios/role_directories.rs)
- `system-scenario:deployment/role-startup-sigterm` · [definition](../system-test-runner/src/scenarios/role_startup.rs)
- `system-scenario:web-ui/installation` · [definition](../system-test-runner/src/scenarios/web_ui/installation.rs)

**System secondary**

- `system-scenario:auth-2/jwt-keys` · [definition](../system-test-runner/src/scenarios/auth_sources.rs)
- `system-scenario:auth-2/ldap-bind` · [definition](../system-test-runner/src/scenarios/auth_sources.rs)
- `system-scenario:auth-2/mixed-identity` · [definition](../system-test-runner/src/scenarios/auth_sources.rs)
- `system-scenario:auth-g1/connector-identity` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:auth-g1/direct-https` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:auth-g1/insecure` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:auth-g1/query-identity` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:auth-g1/trusted-proxy` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:connector/hive-cache-flush` · [definition](../system-test-runner/src/scenarios/hive_cache_flush.rs)
- `system-scenario:connector/hive-hms-cache` · [definition](../system-test-runner/src/scenarios/hive_hms_cache.rs)
- `system-scenario:membership/duplicate-coordinator-installation` · [definition](../system-test-runner/src/scenarios/worker_membership/node_names.rs)
- `system-scenario:membership/duplicate-worker-installations` · [definition](../system-test-runner/src/scenarios/worker_membership/node_names.rs)
- `system-scenario:oauth/access-tokens` · [definition](../system-test-runner/src/scenarios/oauth/access_tokens.rs)
- `system-scenario:oauth/external-authentication` · [definition](../system-test-runner/src/scenarios/oauth/external_authentication.rs)
- `system-scenario:oauth/refresh` · [definition](../system-test-runner/src/scenarios/oauth/refresh.rs)
- `system-scenario:oauth/rest-user-sessions` · [definition](../system-test-runner/src/scenarios/oauth/rest_user_sessions.rs)
- `system-scenario:oauth/web-ui-jwt` · [definition](../system-test-runner/src/scenarios/oauth/web_ui_jwt.rs)
- `system-scenario:oauth/web-ui-oauth2` · [definition](../system-test-runner/src/scenarios/oauth/web_ui_oauth2.rs)
- `system-scenario:query-concurrency/file-resource-groups` · [definition](../system-test-runner/src/scenarios/query_concurrency/file_resource_groups.rs)
- `system-scenario:query-concurrency/resource-group-memory` · [definition](../system-test-runner/src/scenarios/query_concurrency/resource_group_memory.rs)
- `system-scenario:query-concurrency/resource-group-quotas` · [definition](../system-test-runner/src/scenarios/query_concurrency/resource_group_quotas.rs)
- `system-scenario:web-ui/authentication` · [definition](../system-test-runner/src/scenarios/web_ui/authentication.rs)

### `role.health`

Native role health discovery and endpoint behavior

**System primary**

- `system-scenario:auth-2/ldap-concurrency` · [definition](../system-test-runner/src/scenarios/auth_sources.rs)
- `system-scenario:deployment/role-health-trino-484` · [definition](../system-test-runner/src/scenarios/role_directories/health.rs)
- `system-scenario:work-termination/fe-root-panic` · [definition](../system-test-runner/src/scenarios/work_termination.rs)
- `system-scenario:work-termination/worker-control-panic` · [definition](../system-test-runner/src/scenarios/work_termination.rs)

**System secondary**

- `system-scenario:auth-g2/rule-lifecycle` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:query-concurrency/file-resource-groups` · [definition](../system-test-runner/src/scenarios/query_concurrency/file_resource_groups.rs)
- `system-scenario:query-concurrency/resource-group-memory` · [definition](../system-test-runner/src/scenarios/query_concurrency/resource_group_memory.rs)

### `row-type`

ROW fields, nested structure, ordering, and type compatibility

**SQL primary**

- `sql-case:complex-type/b7a_row_field_contract`
- `sql-case:complex-type/b7e_nested_value_contract`
- `sql-case:complex-type/complex_nested_map_array_access`
- `sql-case:complex-type/complex_prune_nested`
- `sql-case:complex-type/complex_struct_prune`
- `sql-case:complex-type/complex_struct_union_field_order`
- `sql-case:complex-type/complex_struct_uppercase`
- `sql-case:complex-type/row_projection`
- `sql-case:complex-type/temporal_nested_grouping`
- `sql-case:hive/hive_nested_projection`

**System primary**

- `system-scenario:connector/hive-nested-projection` · [definition](../system-test-runner/src/scenarios/hive_nested_projection.rs)

### `rpc.ingress`

Native request bounds, admission, and concurrent control

**System primary**

- `system-scenario:control-rpc/observation-isolation` · [definition](../system-test-runner/src/scenarios/control_rpc_progress.rs)
- `system-scenario:rpc-ingress/apply-reply-capacity-refusal` · [definition](../system-test-runner/src/scenarios/rpc_ingress.rs)
- `system-scenario:rpc-ingress/async-scheduling-pressure` · [definition](../system-test-runner/src/scenarios/rpc_ingress.rs)
- `system-scenario:rpc-ingress/blocking-saturation-control` · [definition](../system-test-runner/src/scenarios/rpc_ingress.rs)
- `system-scenario:rpc-ingress/concurrent-frame-receive` · [definition](../system-test-runner/src/scenarios/rpc_ingress/receive.rs)
- `system-scenario:rpc-ingress/concurrent-short-statements` · [definition](../system-test-runner/src/scenarios/result_delivery_concurrency.rs)
- `system-scenario:rpc-ingress/current-gate-observation` · [definition](../system-test-runner/src/scenarios/rpc_ingress.rs)
- `system-scenario:rpc-ingress/outer-preflight-rejection` · [definition](../system-test-runner/src/scenarios/rpc_ingress.rs)
- `system-scenario:rpc-ingress/partial-body-deadline` · [definition](../system-test-runner/src/scenarios/rpc_ingress.rs)
- `system-scenario:rpc-ingress/query-message-bounds` · [definition](../system-test-runner/src/scenarios/rpc_ingress.rs)
- `system-scenario:rpc-ingress/unused-create-disposal-control` · [definition](../system-test-runner/src/scenarios/rpc_ingress.rs)

### `rpc.trust`

Role-local transport authentication and authorization

**System primary**

- `system-scenario:auth-g1/direct-https` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:rpc-trust/automatic-dns` · [definition](../system-test-runner/src/scenarios/rpc_trust.rs)
- `system-scenario:rpc-trust/automatic-encoded-ip` · [definition](../system-test-runner/src/scenarios/rpc_trust.rs)
- `system-scenario:rpc-trust/directional-automatic-dns` · [definition](../system-test-runner/src/scenarios/runtime_filter.rs)
- `system-scenario:rpc-trust/directional-pem-ip` · [definition](../system-test-runner/src/scenarios/runtime_filter.rs)
- `system-scenario:rpc-trust/directional-plaintext-ip` · [definition](../system-test-runner/src/scenarios/runtime_filter.rs)
- `system-scenario:rpc-trust/pem-encoded-ip` · [definition](../system-test-runner/src/scenarios/rpc_trust.rs)
- `system-scenario:rpc-trust/pem-ip` · [definition](../system-test-runner/src/scenarios/rpc_trust.rs)
- `system-scenario:rpc-trust/plaintext-ip` · [definition](../system-test-runner/src/scenarios/rpc_trust.rs)
- `system-scenario:rpc-trust/reject-automatic-pem-mismatch` · [definition](../system-test-runner/src/scenarios/rpc_trust.rs)
- `system-scenario:rpc-trust/reject-jwt-domain-mismatch` · [definition](../system-test-runner/src/scenarios/rpc_trust.rs)
- `system-scenario:rpc-trust/reject-plaintext-tls-mismatch` · [definition](../system-test-runner/src/scenarios/rpc_trust.rs)
- `system-scenario:rpc-trust/vended-credential-transport-parity` · [definition](../system-test-runner/src/scenarios/rpc_trust.rs)
- `system-scenario:rpc-trust/vended-credential-transport-parity-automatic` · [definition](../system-test-runner/src/scenarios/rpc_trust.rs)
- `system-scenario:rpc-trust/vended-credential-transport-parity-pem` · [definition](../system-test-runner/src/scenarios/rpc_trust.rs)

### `runtime-filter`

Runtime filter generation, delivery, and safe application

**SQL primary**

- `sql-case:runtime-filter/cross_fragment_runtime_filter_shape`
- `sql-case:runtime-filter/runtime_filter_active_same_be_partial_coverage`
- `sql-case:runtime-filter/runtime_filter_anti_join_not_exists`
- `sql-case:runtime-filter/runtime_filter_bitset`
- `sql-case:runtime-filter/runtime_filter_bitset_decimal_width`
- `sql-case:runtime-filter/runtime_filter_bitset_with_or`
- `sql-case:runtime-filter/runtime_filter_complete_only_cross_process`
- `sql-case:runtime-filter/runtime_filter_complete_only_inner_join`
- `sql-case:runtime-filter/runtime_filter_complete_only_semi_join`
- `sql-case:runtime-filter/runtime_filter_cross_exchange`
- `sql-case:runtime-filter/runtime_filter_cross_fragment_shuffle`
- `sql-case:runtime-filter/runtime_filter_distributed_bilateral_probe`
- `sql-case:runtime-filter/runtime_filter_distributed_broadcast_anyof`
- `sql-case:runtime-filter/runtime_filter_distributed_cross_process`
- `sql-case:runtime-filter/runtime_filter_distributed_partitioned_probe`
- `sql-case:runtime-filter/runtime_filter_equivalence`
- `sql-case:runtime-filter/runtime_filter_global_exceed_limit`
- `sql-case:runtime-filter/runtime_filter_in_subquery`
- `sql-case:runtime-filter/runtime_filter_inner_join`
- `sql-case:runtime-filter/runtime_filter_inner_join_build_predicate`
- `sql-case:runtime-filter/runtime_filter_inner_join_mixed_null_safe_composite_key`
- `sql-case:runtime-filter/runtime_filter_inner_join_null_key_semantics`
- `sql-case:runtime-filter/runtime_filter_inner_join_null_safe_equal`
- `sql-case:runtime-filter/runtime_filter_inner_join_null_safe_string_key`
- `sql-case:runtime-filter/runtime_filter_inner_join_selective`
- `sql-case:runtime-filter/runtime_filter_left_join_preserve`
- `sql-case:runtime-filter/runtime_filter_left_semi_null_probe`
- `sql-case:runtime-filter/runtime_filter_low_cardinality_value_domain`
- `sql-case:runtime-filter/runtime_filter_membership_binary_key`
- `sql-case:runtime-filter/runtime_filter_multi_columns`
- `sql-case:runtime-filter/runtime_filter_ordered_nested_payload`
- `sql-case:runtime-filter/runtime_filter_ordered_timestamp_zone_key`
- `sql-case:runtime-filter/runtime_filter_outer_cross_exchange_guard`
- `sql-case:runtime-filter/runtime_filter_partial_exceed`
- `sql-case:runtime-filter/runtime_filter_partition_crash`
- `sql-case:runtime-filter/runtime_filter_profile_probe`
- `sql-case:runtime-filter/runtime_filter_project_setop_remap`
- `sql-case:runtime-filter/runtime_filter_push_down_grf_broadcast`
- `sql-case:runtime-filter/runtime_filter_push_down_on_left_join`
- `sql-case:runtime-filter/runtime_filter_right_join_preserve`
- `sql-case:runtime-filter/runtime_filter_right_semi_residual_predicate`
- `sql-case:runtime-filter/runtime_filter_row_group_prune`
- `sql-case:runtime-filter/runtime_filter_semi_anti_orientation`
- `sql-case:runtime-filter/runtime_filter_semi_join_exists`
- `sql-case:runtime-filter/runtime_filter_three_table_chain`
- `sql-case:runtime-filter/runtime_filter_topn_planner_generated`
- `sql-case:runtime-filter/runtime_filter_typed_keys`
- `sql-case:runtime-filter/scan_waits`

**System primary**

- `system-scenario:connector/hive-dynamic-open` · [definition](../system-test-runner/src/scenarios/hive_dynamic_open.rs)
- `system-scenario:runtime-filter/accepted-after-ack-drop` · [definition](../system-test-runner/src/scenarios/runtime_filter.rs)
- `system-scenario:runtime-filter/cancel-terminal-ack-replay` · [definition](../system-test-runner/src/scenarios/runtime_filter.rs)
- `system-scenario:runtime-filter/feedback-contract-digest-corrupt` · [definition](../system-test-runner/src/scenarios/runtime_filter.rs)
- `system-scenario:runtime-filter/feedback-unavailable` · [definition](../system-test-runner/src/scenarios/runtime_filter.rs)
- `system-scenario:runtime-filter/final-node-execution-diagnostics` · [definition](../system-test-runner/src/scenarios/runtime_filter/final_node_execution.rs)
- `system-scenario:runtime-filter/foreign-attempt-rejection` · [definition](../system-test-runner/src/scenarios/runtime_filter.rs)
- `system-scenario:runtime-filter/late-filter` · [definition](../system-test-runner/src/scenarios/runtime_filter/late_filter.rs)
- `system-scenario:runtime-filter/partitioned-feedback-pruning` · [definition](../system-test-runner/src/scenarios/runtime_filter.rs)

**System secondary**

- `system-scenario:rpc-trust/directional-automatic-dns` · [definition](../system-test-runner/src/scenarios/runtime_filter.rs)
- `system-scenario:rpc-trust/directional-pem-ip` · [definition](../system-test-runner/src/scenarios/runtime_filter.rs)
- `system-scenario:rpc-trust/directional-plaintext-ip` · [definition](../system-test-runner/src/scenarios/runtime_filter.rs)

### `scalar-function`

Scalar function binding, admission, and general evaluation

**SQL primary**

- `sql-case:function/deep_reentry_results`
- `sql-case:function/function_binary_functions`
- `sql-case:function/function_binary_type`
- `sql-case:function/function_call_visibility`
- `sql-case:function/function_color`
- `sql-case:function/function_filter_same_columns`
- `sql-case:function/function_intrinsic_admission`
- `sql-case:function/function_ip_address`
- `sql-case:function/function_named_arguments`
- `sql-case:function/function_synopse`
- `sql-case:function/function_typeof`
- `sql-case:function/function_typeof_temporal`
- `sql-case:function/function_uuid`
- `sql-case:function/murmur_numeric_text`

### `scalar-function.control`

Conditional scalar evaluation, null propagation, and argument demand

**SQL primary**

- `sql-case:function/function_conditional`
- `sql-case:function/function_greatest_least_coalesce_datetime`
- `sql-case:function/strict_unary_nullable_argument`
- `sql-case:project/project_case_coalesce`

**SQL secondary**

- `sql-case:function/trc12_format`

### `scalar-function.numeric`

Numeric scalar functions and arithmetic or bitwise operator semantics

**SQL primary**

- `sql-case:function/function_cbrt`
- `sql-case:function/function_math`
- `sql-case:function/function_number`
- `sql-case:function/function_round`
- `sql-case:project/project_abs_largeint_boundary`
- `sql-case:project/project_bitnot_operator_semantics`
- `sql-case:project/trino_float_operators`
- `sql-case:project/trino_integer_semantics`

### `scalar-function.string`

String matching, pattern functions, and character operations

**SQL primary**

- `sql-case:function/function_regex`
- `sql-case:function/function_substr`
- `sql-case:function/function_translate`
- `sql-case:function/function_trim_overlay`
- `sql-case:function/trc12_format`
- `sql-case:project/project_locate_semantics`
- `sql-case:project/project_string_edge_semantics`
- `sql-case:project/project_string_functions`
- `sql-case:project/project_string_int_argument_semantics`
- `sql-case:project/project_string_length_limit_semantics`
- `sql-case:project/trc_6b_character_like`

### `scalar-function.temporal`

Date and time functions, formatting, and boundary arithmetic

**SQL primary**

- `sql-case:function/function_date_format`
- `sql-case:project/project_date_add_invalid_input_null_semantics`
- `sql-case:project/project_date_function_semantics`
- `sql-case:project/project_date_trunc_months_diff_boundary_semantics`

**SQL secondary**

- `sql-case:function/function_to_datetime`
- `sql-case:function/function_typeof_temporal`
- `sql-case:join/temporal_zoned_shuffle`
- `sql-case:materialized-view/b8a_mv_definition_effects`

**System secondary**

- `system-scenario:connector/hive-temporal-files` · [definition](../system-test-runner/src/scenarios/hive_temporal_files.rs)

### `scan.parallelism`

Data-split placement and scan producer execution across pipelines

**System primary**

- `system-scenario:connector/hive-incremental-splits` · [definition](../system-test-runner/src/scenarios/hive_incremental_splits.rs)
- `system-scenario:connector/hive-split-pressure` · [definition](../system-test-runner/src/scenarios/hive_split_pressure.rs)
- `system-scenario:scan/build-before-probe` · [definition](../system-test-runner/src/scenarios/scan_order.rs)
- `system-scenario:scan/iceberg-cache-affinity` · [definition](../system-test-runner/src/scenarios/iceberg_large_read.rs)
- `system-scenario:scan/iceberg-cache-catalog-eligibility` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:scan/iceberg-cache-preference-off` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:scan/iceberg-cache-preferred-default` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:scan/iceberg-cache-preferred-one` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:scan/iceberg-cache-zero-ttl-off` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:scan/iceberg-cache-zero-ttl-on` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:scan/multi-split-dop` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:scan/producer-readiness` · [definition](../system-test-runner/src/scenarios/scan_readiness.rs)

**System secondary**

- `system-scenario:connector/hive-dynamic-open` · [definition](../system-test-runner/src/scenarios/hive_dynamic_open.rs)
- `system-scenario:connector/hive-parquet-pruning` · [definition](../system-test-runner/src/scenarios/hive_parquet_pruning.rs)
- `system-scenario:connector/hive-parquet-scan` · [definition](../system-test-runner/src/scenarios/hive_parquet_scan.rs)

### `set-operation`

UNION, INTERSECT, and EXCEPT alignment, duplicates, and null behavior

**SQL primary**

- `sql-case:set-op/b7a_map_set_identity`
- `sql-case:set-op/set_all_multiplicity`
- `sql-case:set-op/set_chain_ops`
- `sql-case:set-op/set_distinct_distributed_coercion`
- `sql-case:set-op/set_distinct_distributed_float`
- `sql-case:set-op/set_except_basic`
- `sql-case:set-op/set_except_multi_stage_null`
- `sql-case:set-op/set_except_three_stage_null_duplicates`
- `sql-case:set-op/set_except_varchar_cast`
- `sql-case:set-op/set_except_with_null`
- `sql-case:set-op/set_intersect_basic`
- `sql-case:set-op/set_intersect_multi_column_null`
- `sql-case:set-op/set_intersect_three_way_null_duplicates`
- `sql-case:set-op/set_intersect_with_null`
- `sql-case:set-op/set_retained_shared_cte_distinct`
- `sql-case:set-op/set_union_all_duplicates`
- `sql-case:set-op/set_union_all_projection_alignment`
- `sql-case:set-op/set_union_all_then_group`
- `sql-case:set-op/set_union_distinct_decimal_const_scale`
- `sql-case:set-op/set_union_distinct_decimal_null`
- `sql-case:set-op/set_union_distinct_dedup`
- `sql-case:set-op/set_union_distinct_nan_dedup`
- `sql-case:set-op/set_union_distinct_with_null`
- `sql-case:set-op/set_union_mixed_all_distinct_chain`

### `sort`

Ordering and ordered Top-N selection, including tie and null behavior

**SQL primary**

- `sql-case:sort/filter_project_sort_limit_combo`
- `sql-case:sort/order_by_output_columns`
- `sql-case:sort/order_by_window_and_distinct`
- `sql-case:sort/pattern_order`
- `sql-case:sort/sort_case_non_finite_float_null_semantics`
- `sql-case:sort/sort_case_non_finite_math_null_semantics`
- `sql-case:sort/sort_expression_distance`
- `sql-case:sort/sort_hidden_expression_order`
- `sql-case:sort/sort_multi_key`
- `sql-case:sort/sort_non_finite_float_null_semantics`
- `sql-case:sort/topn_large_k_limit_offset`
- `sql-case:sort/topn_null_order_limit_offset`
- `sql-case:sort/topn_order_limit`
- `sql-case:sort/topn_order_limit_offset`

**System primary**

- `system-scenario:sort/global-order` · [definition](../system-test-runner/src/scenarios/global_order.rs)

### `sql.cast`

SQL cast admission, value conversion, and row-level conversion errors

**SQL primary**

- `sql-case:complex-type/array_explicit_cast_semantics`
- `sql-case:complex-type/complex_semi_cast`
- `sql-case:complex-type/complex_test_cast_array`
- `sql-case:function/cast_intrinsic_row_error`
- `sql-case:function/function_cast`
- `sql-case:function/function_cast_string_to_datetime`
- `sql-case:function/function_to_datetime`
- `sql-case:hive/hive_scalar_evolution`
- `sql-case:project/project_cast_decimal_empty_string_semantics`
- `sql-case:project/project_cast_json_to_map`
- `sql-case:project/project_cast_json_to_struct`
- `sql-case:project/project_cast_large_int_to_datetime`
- `sql-case:project/project_cast_string_sign_to_int`
- `sql-case:project/project_cast_time_semantics`
- `sql-case:project/project_cast_varchar_to_boolean_numeric_semantics`
- `sql-case:project/trc_6b_cast_contexts`

**System primary**

- `system-scenario:connector/hive-temporal-files` · [definition](../system-test-runner/src/scenarios/hive_temporal_files.rs)

### `sql.prepared`

SQL prepared-statement binding and parameter execution

**SQL primary**

- `sql-case:project/trino_prepared_statements`

**SQL secondary**

- `sql-case:session/session_prepared_identity`

**System secondary**

- `system-scenario:auth-g2/rule-lifecycle` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g3/mv-read` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-context` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:query-concurrency/file-resource-groups` · [definition](../system-test-runner/src/scenarios/query_concurrency/file_resource_groups.rs)
- `system-scenario:query-concurrency/resource-group-memory` · [definition](../system-test-runner/src/scenarios/query_concurrency/resource_group_memory.rs)

### `sql.session`

SQL session configuration and property semantics

**SQL primary**

- `sql-case:iceberg/partition_filter_required`
- `sql-case:session/execution_policy`
- `sql-case:session/iceberg_read_block_session_properties`
- `sql-case:session/join_distribution_session_properties`
- `sql-case:session/join_reordering_session_properties`
- `sql-case:session/session_admission_errors`
- `sql-case:session/session_prepared_identity`
- `sql-case:session/session_property_registry`
- `sql-case:session/trc5e_trino_session_semantics`

**SQL secondary**

- `sql-case:session/query_memory_per_node`
- `sql-case:session/required_workers`
- `sql-case:sql-reject/iceberg_object_lookup`

**System primary**

- `system-scenario:auth-10/ldap-group-access` · [definition](../system-test-runner/src/scenarios/auth_sources.rs)
- `system-scenario:auth-10/ldap-groups` · [definition](../system-test-runner/src/scenarios/auth_sources.rs)
- `system-scenario:auth-2/mixed-identity` · [definition](../system-test-runner/src/scenarios/auth_sources.rs)
- `system-scenario:oauth/session-authorization` · [definition](../system-test-runner/src/scenarios/oauth/session_authorization.rs)

**System secondary**

- `system-scenario:auth-g1/connector-identity` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:auth-g1/direct-https` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:auth-g1/insecure` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:auth-g1/query-identity` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:auth-g1/trusted-proxy` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:auth-g2/actions` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g3/mv-maintenance` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:connector/hive-metadata-queries` · [definition](../system-test-runner/src/scenarios/hive_metadata_queries.rs)
- `system-scenario:connector/hive-scan-statistics` · [definition](../system-test-runner/src/scenarios/hive_scan_statistics.rs)
- `system-scenario:connector/static-page-index-defaults` · [definition](../system-test-runner/src/scenarios/connector.rs)
- `system-scenario:execution-failure/cluster-memory-limits` · [definition](../system-test-runner/src/scenarios/execution_failure/cluster_memory_limits.rs)
- `system-scenario:execution-failure/heterogeneous-query-memory-limits-per-node` · [definition](../system-test-runner/src/scenarios/execution_failure/heterogeneous.rs)
- `system-scenario:oauth/migration-sql-catalog` · [definition](../system-test-runner/src/scenarios/oauth/migration_sql_catalog.rs)
- `system-scenario:query-concurrency/file-resource-groups` · [definition](../system-test-runner/src/scenarios/query_concurrency/file_resource_groups.rs)
- `system-scenario:query-output/single-statement-and-effects` · [definition](../system-test-runner/src/scenarios/query_output.rs)
- `system-scenario:trino-protocol/session-effects` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)
- `system-scenario:trino-protocol/shared-client-session-and-control` · [definition](../system-test-runner/src/scenarios/sql_client.rs)

### `sql.syntax`

SQL parsing, syntax boundaries, and unsupported command forms

**SQL primary**

- `sql-case:project/trc5e_deep_nesting`
- `sql-case:project/trc5e_trino_lexical_semantics`
- `sql-case:sql-reject/command_family_drift`
- `sql-case:sql-reject/trailing_token_drift`

**SQL secondary**

- `sql-case:sql-reject/metadata_admission`

**System secondary**

- `system-scenario:auth-g3/mv-ownership` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g3/view-commands` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)

### `state.lifecycle`

Coordinator state lifecycle and restart behavior

**SQL primary**

- `sql-case:statistics/runtime_state_cut`

**System primary**

- `system-scenario:coordinator-lifecycle/static-file-disposable-carrier` · [definition](../system-test-runner/src/scenarios/coordinator_lifecycle.rs)

### `statistics`

Statistics collection, publication, visibility, and cardinality estimation

**SQL primary**

- `sql-case:statistics/analyze_admission_errors`
- `sql-case:statistics/analyze_ndv_join`
- `sql-case:statistics/analyze_reordered_columns`
- `sql-case:statistics/analyze_synchronous_terminal`
- `sql-case:statistics/analyze_target_replaced`
- `sql-case:statistics/ancestor_ndv_survives_table_advance`
- `sql-case:statistics/collect_on_write_snapshot_truth`
- `sql-case:statistics/collect_on_write_spark_parent`
- `sql-case:statistics/iceberg_statistics_puffin_read_by_spark`
- `sql-case:statistics/insert_updates_only_columns_with_ndv`
- `sql-case:statistics/ndv_after_type_widening`
- `sql-case:statistics/ndv_merges_from_separate_snapshots`
- `sql-case:statistics/ndv_restarts_after_truncate`
- `sql-case:statistics/ndv_survives_row_level_dml`
- `sql-case:statistics/optimize_retains_statistics`
- `sql-case:statistics/partial_analyze_keeps_other_columns`
- `sql-case:statistics/show_stats_for_contract`
- `sql-case:statistics/show_stats_with_older_ndv`
- `sql-case:statistics/stats_aggregate_group_ndv`
- `sql-case:statistics/stats_catalog_row_count_not_table_name`
- `sql-case:statistics/stats_multikey_join_ndv`
- `sql-case:statistics/stats_no_collapse_and_chain`
- `sql-case:statistics/stats_or_selectivity`
- `sql-case:statistics/stats_outer_semi_anti_card`
- `sql-case:statistics/stats_overflow_saturation`
- `sql-case:statistics/stats_setop_rowcount`
- `sql-case:statistics/stats_temporal_range`
- `sql-case:trino-reference/trino_rest_puffin_show_stats`

**SQL secondary**

- `sql-case:iceberg-compatibility/spark_rest_minio_orc_scalars`
- `sql-case:iceberg-ddl/schema_evolution_date_to_timestamp_widen`
- `sql-case:trino-reference/iceberg_table_changes_window`

**System primary**

- `system-scenario:statistics/aggregate-and-collect-on-write` · [definition](../system-test-runner/src/scenarios/distributed_writer.rs)

**System secondary**

- `system-scenario:auth-g2/actions` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-metadata` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:connector/iceberg-complex-defaults` · [definition](../system-test-runner/src/scenarios/iceberg_complex_defaults.rs)

### `subquery`

Subquery evaluation, cardinality checks, and correlated results

**SQL primary**

- `sql-case:subquery/correlated_count_expression`
- `sql-case:subquery/correlated_scalar_subquery_cardinality`
- `sql-case:subquery/in_subquery_as_a_value`
- `sql-case:subquery/json_mark_membership`
- `sql-case:subquery/json_mark_trino_semantics`
- `sql-case:subquery/lateral`
- `sql-case:subquery/lateral_aggregate`
- `sql-case:subquery/lateral_limit`
- `sql-case:subquery/membership_consumers`
- `sql-case:subquery/nearest_predicates`
- `sql-case:subquery/pivot_subqueries`
- `sql-case:subquery/quantified_comparison`
- `sql-case:subquery/scalar_subquery_multi_row_error`
- `sql-case:subquery/unread_subquery_not_executed`

**SQL secondary**

- `sql-case:complex-type/row_projection`

**System primary**

- `system-scenario:subquery/correlated-membership` · [definition](../system-test-runner/src/scenarios/correlated_membership.rs)

**System secondary**

- `system-scenario:auth-g4/policy-context` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-insert` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-sources` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)

### `table-function`

Table function binding, output rows, and use as a relation

**SQL primary**

- `sql-case:table-function/table_function_unnest_basic`
- `sql-case:table-function/table_function_unnest_cross_empty_result`
- `sql-case:table-function/table_function_unnest_left_join_empty_null`
- `sql-case:table-function/table_function_unnest_multi_array_uneven_left_join`
- `sql-case:table-function/table_function_unnest_multi_array_zip`
- `sql-case:table-function/table_function_unnest_outer_if`
- `sql-case:table-function/trc12_json_table`
- `sql-case:table-function/trino_exclude_columns`
- `sql-case:table-function/trino_table_sequence`
- `sql-case:table-function/trino_table_sequence_cte`
- `sql-case:table-function/trino_table_sequence_insert`
- `sql-case:table-function/trino_table_sequence_view`
- `sql-case:table-function/trino_unnest_column_naming`
- `sql-case:trino-reference/iceberg_table_changes_window`

**System primary**

- `system-scenario:auth-g2/change-window` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g3/view-functions` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-events` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)

**System secondary**

- `system-scenario:catalog-publication/atomic-replacement` · [definition](../system-test-runner/src/scenarios/catalog_publication.rs)
- `system-scenario:connector/iceberg-complex-defaults` · [definition](../system-test-runner/src/scenarios/iceberg_complex_defaults.rs)
- `system-scenario:connector/static-catalog-placement` · [definition](../system-test-runner/src/scenarios/static_catalog_placement.rs)
- `system-scenario:iceberg/multi-file-range-reads` · [definition](../system-test-runner/src/scenarios/iceberg_range_reads.rs)

### `table-maintenance`

Snapshot expiration, file compaction, and maintenance procedures

**SQL primary**

- `sql-case:iceberg-compatibility/spark_v2_upgrade_optimize_unnumbered_history`
- `sql-case:iceberg-compatibility/spark_v3_optimize_preserves_row_ids`
- `sql-case:iceberg/iceberg_v3_expire_snapshots`
- `sql-case:iceberg/iceberg_v3_optimize_compact_data_files`
- `sql-case:iceberg/iceberg_v3_optimize_row_lineage`
- `sql-case:iceberg/iceberg_v3_remove_orphan_files`
- `sql-case:iceberg/iceberg_v3_rewrite_manifests`
- `sql-case:iceberg/optimize_parameters`
- `sql-case:iceberg/optimize_trino_selection`
- `sql-case:iceberg/rollback_to_snapshot`

**SQL secondary**

- `sql-case:mv-storage/mv_manual_maintenance`

**System primary**

- `system-scenario:connector/glue-native-maintenance` · [definition](../system-test-runner/src/scenarios/glue_native_maintenance.rs)
- `system-scenario:table-maintenance/snapshot-recovery` · [definition](../system-test-runner/src/scenarios/table_maintenance/recovery.rs)
- `system-scenario:table-maintenance/target-replacement` · [definition](../system-test-runner/src/scenarios/table_maintenance.rs)

**System secondary**

- `system-scenario:auth-g2/actions` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g3/mv-maintenance` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-mutations` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:catalog-publication/expiry-concurrency` · [definition](../system-test-runner/src/scenarios/catalog_publication.rs)

### `task.lifecycle`

Native Task creation, progress, retry, and closure

**SQL primary**

- `sql-case:query-lifecycle/task-create-ack-loss`
- `sql-case:query-lifecycle/task-creation-header-ack-loss`
- `sql-case:query-lifecycle/task-status-subscription-recovery`
- `sql-case:query-lifecycle/task-update-ack-loss`

**System primary**

- `system-scenario:control-rpc/attempt-panic` · [definition](../system-test-runner/src/scenarios/control_rpc_progress/attempt_panic.rs)
- `system-scenario:control-rpc/local-refusal` · [definition](../system-test-runner/src/scenarios/control_rpc_progress.rs)
- `system-scenario:execution-failure/accepted-prepared-failure-delayed-exit` · [definition](../system-test-runner/src/scenarios/execution_failure_prepared.rs)
- `system-scenario:execution-failure/last-driver-failure-group-stop` · [definition](../system-test-runner/src/scenarios/execution_failure.rs)
- `system-scenario:execution-failure/node-execution-owner-panic-held-prepared-isolation` · [definition](../system-test-runner/src/scenarios/execution_failure_prepared.rs)
- `system-scenario:execution-failure/node-execution-owner-panic-isolation` · [definition](../system-test-runner/src/scenarios/execution_failure_prepared.rs)
- `system-scenario:execution-failure/node-execution-owner-panic-retained-isolation` · [definition](../system-test-runner/src/scenarios/execution_failure_prepared.rs)
- `system-scenario:query-concurrency/late-node-execution-abandonment` · [definition](../system-test-runner/src/scenarios/query_concurrency.rs)
- `system-scenario:query-concurrency/remote-cleanup-retires` · [definition](../system-test-runner/src/scenarios/query_concurrency.rs)
- `system-scenario:query-concurrency/subscription-liveness` · [definition](../system-test-runner/src/scenarios/query_concurrency/subscription_liveness.rs)
- `system-scenario:rpc-ingress/registry-contention-control` · [definition](../system-test-runner/src/scenarios/rpc_ingress.rs)
- `system-scenario:task-creation/accepted-preparation-control-races` · [definition](../system-test-runner/src/scenarios/task_creation.rs)
- `system-scenario:task-creation/foreign-task-receipt` · [definition](../system-test-runner/src/scenarios/query_lifecycle/task_protocol_fences.rs)
- `system-scenario:task-creation/frozen-replay-and-membership` · [definition](../system-test-runner/src/scenarios/task_creation.rs)
- `system-scenario:task-creation/node-execution-observation-resume` · [definition](../system-test-runner/src/scenarios/task_creation.rs)
- `system-scenario:task-creation/normal-close-retention` · [definition](../system-test-runner/src/scenarios/task_creation.rs)
- `system-scenario:task-creation/rejected-after-apply` · [definition](../system-test-runner/src/scenarios/query_lifecycle/task_protocol_fences.rs)
- `system-scenario:task-lifecycle/distributed-baseline` · [definition](../system-test-runner/src/scenarios/query_lifecycle.rs)
- `system-scenario:task-status/data-outage-recovers` · [definition](../system-test-runner/src/scenarios/query_lifecycle/data_outage.rs)
- `system-scenario:task-status/foreign-process` · [definition](../system-test-runner/src/scenarios/query_lifecycle/task_protocol_fences.rs)

**System secondary**

- `system-scenario:connector/hive-incremental-splits` · [definition](../system-test-runner/src/scenarios/hive_incremental_splits.rs)
- `system-scenario:connector/hive-split-pressure` · [definition](../system-test-runner/src/scenarios/hive_split_pressure.rs)
- `system-scenario:query-concurrency/resource-group-memory` · [definition](../system-test-runner/src/scenarios/query_concurrency/resource_group_memory.rs)
- `system-scenario:query-concurrency/resource-group-quotas` · [definition](../system-test-runner/src/scenarios/query_concurrency/resource_group_quotas.rs)
- `system-scenario:query-concurrency/success-before-release-ack` · [definition](../system-test-runner/src/scenarios/query_concurrency/success_before_release.rs)
- `system-scenario:rpc-ingress/concurrent-frame-receive` · [definition](../system-test-runner/src/scenarios/rpc_ingress/receive.rs)
- `system-scenario:rpc-ingress/unused-create-disposal-control` · [definition](../system-test-runner/src/scenarios/rpc_ingress.rs)
- `system-scenario:trino-protocol/delete-cancels` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)
- `system-scenario:web-ui/execution-diagnostics` · [definition](../system-test-runner/src/scenarios/web_ui/execution_diagnostics.rs)
- `system-scenario:work-termination/worker-shutdown-pending-cleanup` · [definition](../system-test-runner/src/scenarios/work_termination.rs)

### `task.preparation`

Task preparation admission, resource custody, and independent progress

**System primary**

- `system-scenario:task-creation/preparation-byte-capacity` · [definition](../system-test-runner/src/scenarios/preparation_capacity.rs)
- `system-scenario:task-creation/preparation-cross-backend-nonparking` · [definition](../system-test-runner/src/scenarios/preparation_capacity.rs)
- `system-scenario:task-creation/preparation-fifo-capacity` · [definition](../system-test-runner/src/scenarios/preparation_capacity.rs)
- `system-scenario:task-creation/preparation-same-batch-fast-slow` · [definition](../system-test-runner/src/scenarios/preparation_capacity.rs)

### `trino.client`

SQL client session, statement completion, and query control

**System primary**

- `system-scenario:auth-2/ldap-bind` · [definition](../system-test-runner/src/scenarios/auth_sources.rs)
- `system-scenario:auth-g1/insecure` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:oauth/external-authentication` · [definition](../system-test-runner/src/scenarios/oauth/external_authentication.rs)
- `system-scenario:tools/trino-query` · [definition](../system-test-runner/src/scenarios/query_tool.rs)
- `system-scenario:trino-protocol/shared-client-ctas-count` · [definition](../system-test-runner/src/scenarios/sql_client_ctas.rs)
- `system-scenario:trino-protocol/shared-client-session-and-control` · [definition](../system-test-runner/src/scenarios/sql_client.rs)
- `system-scenario:web-ui/authentication` · [definition](../system-test-runner/src/scenarios/web_ui/authentication.rs)
- `system-scenario:web-ui/execution-diagnostics` · [definition](../system-test-runner/src/scenarios/web_ui/execution_diagnostics.rs)
- `system-scenario:web-ui/query-management` · [definition](../system-test-runner/src/scenarios/web_ui/query_management.rs)

**System secondary**

- `system-scenario:auth-g2/query-visibility` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:connector/hive-show-create` · [definition](../system-test-runner/src/scenarios/hive_show_create.rs)
- `system-scenario:oauth/explicit-catalog-credentials` · [definition](../system-test-runner/src/scenarios/oauth/explicit_catalog_credentials.rs)
- `system-scenario:oauth/migration-edge-ui` · [definition](../system-test-runner/src/scenarios/oauth/migration_edge_ui.rs)
- `system-scenario:oauth/migration-sql-catalog` · [definition](../system-test-runner/src/scenarios/oauth/migration_sql_catalog.rs)
- `system-scenario:oauth/refresh` · [definition](../system-test-runner/src/scenarios/oauth/refresh.rs)
- `system-scenario:oauth/session-authorization` · [definition](../system-test-runner/src/scenarios/oauth/session_authorization.rs)

### `trino.interop`

Compatibility with Trino clients and independent Trino oracles

**SQL primary**

- `sql-case:hive/hive_redirect_both`
- `sql-case:hive/hive_redirect_direct`
- `sql-case:hive/hive_reference_orders` (paused: The reference also reads partitioned ORC and Parquet files.)

**System primary**

- `system-scenario:oauth/migration-edge-ui` · [definition](../system-test-runner/src/scenarios/oauth/migration_edge_ui.rs)
- `system-scenario:oauth/migration-sql-catalog` · [definition](../system-test-runner/src/scenarios/oauth/migration_sql_catalog.rs)
- `system-scenario:trino-interop/encoding-conformance` · [definition](../system-test-runner/src/scenarios/trino_interop.rs)
- `system-scenario:trino-interop/iceberg-view-roundtrip` · [definition](../system-test-runner/src/scenarios/trino_interop.rs)
- `system-scenario:trino-interop/jdbc-probe` · [definition](../system-test-runner/src/scenarios/trino_interop.rs)
- `system-scenario:trino-interop/official-cli` · [definition](../system-test-runner/src/scenarios/trino_interop.rs)
- `system-scenario:trino-interop/python-dbapi` · [definition](../system-test-runner/src/scenarios/trino_interop.rs)

**System secondary**

- `system-scenario:auth-10/ldap-groups` · [definition](../system-test-runner/src/scenarios/auth_sources.rs)
- `system-scenario:auth-g2/change-window` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g3/mv-maintenance` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g3/mv-ownership` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g3/mv-read` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g3/view-access` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g3/view-functions` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-events` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-read` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:oauth/access-tokens` · [definition](../system-test-runner/src/scenarios/oauth/access_tokens.rs)
- `system-scenario:oauth/explicit-catalog-credentials` · [definition](../system-test-runner/src/scenarios/oauth/explicit_catalog_credentials.rs)
- `system-scenario:oauth/external-authentication` · [definition](../system-test-runner/src/scenarios/oauth/external_authentication.rs)
- `system-scenario:oauth/gateway-cutover` · [definition](../system-test-runner/src/scenarios/oauth/gateway_cutover.rs)
- `system-scenario:oauth/refresh` · [definition](../system-test-runner/src/scenarios/oauth/refresh.rs)
- `system-scenario:oauth/rest-user-sessions` · [definition](../system-test-runner/src/scenarios/oauth/rest_user_sessions.rs)
- `system-scenario:oauth/session-authorization` · [definition](../system-test-runner/src/scenarios/oauth/session_authorization.rs)
- `system-scenario:oauth/table-storage-credentials` · [definition](../system-test-runner/src/scenarios/oauth/table_storage.rs)
- `system-scenario:oauth/web-ui-jwt` · [definition](../system-test-runner/src/scenarios/oauth/web_ui_jwt.rs)
- `system-scenario:oauth/web-ui-oauth2` · [definition](../system-test-runner/src/scenarios/oauth/web_ui_oauth2.rs)

### `trino.protocol`

Trino HTTP statement, metadata, and control protocol behavior

**System primary**

- `system-scenario:auth-2/jwt-keys` · [definition](../system-test-runner/src/scenarios/auth_sources.rs)
- `system-scenario:auth-g1/trusted-proxy` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:auth-g5/proxy` · [definition](../system-test-runner/src/scenarios/auth_g5/proxy.rs)
- `system-scenario:oauth/access-tokens` · [definition](../system-test-runner/src/scenarios/oauth/access_tokens.rs)
- `system-scenario:oauth/refresh` · [definition](../system-test-runner/src/scenarios/oauth/refresh.rs)
- `system-scenario:oauth/web-ui-jwt` · [definition](../system-test-runner/src/scenarios/oauth/web_ui_jwt.rs)
- `system-scenario:oauth/web-ui-oauth2` · [definition](../system-test-runner/src/scenarios/oauth/web_ui_oauth2.rs)
- `system-scenario:query-output/single-statement-and-effects` · [definition](../system-test-runner/src/scenarios/query_output.rs)
- `system-scenario:trino-protocol/command-completion-shape` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)
- `system-scenario:trino-protocol/ddl-update-type` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)
- `system-scenario:trino-protocol/info-and-head` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)
- `system-scenario:trino-protocol/interrupted-response-retry` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)
- `system-scenario:trino-protocol/paging-ack-and-replay` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)
- `system-scenario:trino-protocol/query-history` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)
- `system-scenario:trino-protocol/refusals` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)
- `system-scenario:trino-protocol/row-exceeds-page-budget` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)
- `system-scenario:trino-protocol/session-effects` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)
- `system-scenario:trino-protocol/show-metadata-type-signatures` · [definition](../system-test-runner/src/scenarios/show_metadata_type_signatures.rs)
- `system-scenario:trino-protocol/statement-too-large` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)

**System secondary**

- `system-scenario:auth-g2/query-visibility` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g3/mv-maintenance` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:auth-g4/policy-insert` · [definition](../system-test-runner/src/scenarios/auth_g2.rs)
- `system-scenario:catalog-publication/late-commit-observation` · [definition](../system-test-runner/src/scenarios/catalog_publication.rs)
- `system-scenario:connector/hive-cache-flush` · [definition](../system-test-runner/src/scenarios/hive_cache_flush.rs)
- `system-scenario:connector/hive-hidden-access` · [definition](../system-test-runner/src/scenarios/hive_hidden_access.rs)
- `system-scenario:connector/hive-incremental-splits` · [definition](../system-test-runner/src/scenarios/hive_incremental_splits.rs)
- `system-scenario:connector/hive-show-create` · [definition](../system-test-runner/src/scenarios/hive_show_create.rs)
- `system-scenario:execution-failure/cluster-memory-limits` · [definition](../system-test-runner/src/scenarios/execution_failure/cluster_memory_limits.rs)
- `system-scenario:execution-failure/cluster-memory-pressure` · [definition](../system-test-runner/src/scenarios/execution_failure/cluster_memory_pressure.rs)
- `system-scenario:execution-failure/pool-arbitration` · [definition](../system-test-runner/src/scenarios/execution_failure/pool_arbitration.rs)
- `system-scenario:execution-failure/pool-drain` · [definition](../system-test-runner/src/scenarios/execution_failure/pool_drain.rs)
- `system-scenario:execution-failure/process-memory` · [definition](../system-test-runner/src/scenarios/execution_failure/process_memory.rs)
- `system-scenario:oauth/explicit-catalog-credentials` · [definition](../system-test-runner/src/scenarios/oauth/explicit_catalog_credentials.rs)
- `system-scenario:oauth/external-authentication` · [definition](../system-test-runner/src/scenarios/oauth/external_authentication.rs)
- `system-scenario:oauth/gateway-cutover` · [definition](../system-test-runner/src/scenarios/oauth/gateway_cutover.rs)
- `system-scenario:oauth/migration-edge-ui` · [definition](../system-test-runner/src/scenarios/oauth/migration_edge_ui.rs)
- `system-scenario:oauth/migration-sql-catalog` · [definition](../system-test-runner/src/scenarios/oauth/migration_sql_catalog.rs)
- `system-scenario:oauth/session-authorization` · [definition](../system-test-runner/src/scenarios/oauth/session_authorization.rs)
- `system-scenario:query-cancel/client-abandonment` · [definition](../system-test-runner/src/scenarios/query_lifecycle.rs)
- `system-scenario:query-concurrency/file-resource-groups` · [definition](../system-test-runner/src/scenarios/query_concurrency/file_resource_groups.rs)
- `system-scenario:query-concurrency/resource-group-memory` · [definition](../system-test-runner/src/scenarios/query_concurrency/resource_group_memory.rs)
- `system-scenario:query-concurrency/resource-group-quotas` · [definition](../system-test-runner/src/scenarios/query_concurrency/resource_group_quotas.rs)
- `system-scenario:query-concurrency/success-before-release-ack` · [definition](../system-test-runner/src/scenarios/query_concurrency/success_before_release.rs)
- `system-scenario:query-concurrency/terminal-releases-slot` · [definition](../system-test-runner/src/scenarios/query_concurrency.rs)
- `system-scenario:trino-protocol/delete-cancels` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)
- `system-scenario:trino-protocol/drain` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)
- `system-scenario:trino-protocol/query-observation-and-kill` · [definition](../system-test-runner/src/scenarios/trino_protocol.rs)
- `system-scenario:web-ui/authentication` · [definition](../system-test-runner/src/scenarios/web_ui/authentication.rs)
- `system-scenario:web-ui/execution-diagnostics` · [definition](../system-test-runner/src/scenarios/web_ui/execution_diagnostics.rs)
- `system-scenario:web-ui/installation` · [definition](../system-test-runner/src/scenarios/web_ui/installation.rs)
- `system-scenario:web-ui/query-management` · [definition](../system-test-runner/src/scenarios/web_ui/query_management.rs)

### `variant`

Variant value storage, access, and supported type boundaries

**SQL primary**

- `sql-case:complex-type/variant_native`
- `sql-case:iceberg-ddl/variant_nested`
- `sql-case:iceberg-ddl/variant_requires_v3`

### `window`

Window partitions, frames, offsets, and ranking results

**SQL primary**

- `sql-case:analytic/analytic_avg_rows_sliding`
- `sql-case:analytic/analytic_count_window_nulls`
- `sql-case:analytic/analytic_filter_topn_with_window`
- `sql-case:analytic/analytic_first_last_value_frame`
- `sql-case:analytic/analytic_lag_lead_default`
- `sql-case:analytic/analytic_lead_lag_array_type`
- `sql-case:analytic/analytic_lead_lag_col_default`
- `sql-case:analytic/analytic_lead_lag_multi_type`
- `sql-case:analytic/analytic_min_max_partition`
- `sql-case:analytic/analytic_min_max_smallint_cast_union`
- `sql-case:analytic/analytic_ntile_percentile`
- `sql-case:analytic/analytic_preagg_state_contract`
- `sql-case:analytic/analytic_range_unbounded_current`
- `sql-case:analytic/analytic_range_unbounded_following_full_partition`
- `sql-case:analytic/analytic_row_rank_dense`
- `sql-case:analytic/analytic_rows_following_empty_frame`
- `sql-case:analytic/analytic_sum_rows_cumulative`
- `sql-case:analytic/analytic_test_array_agg_over_window`
- `sql-case:analytic/analytic_test_basic_multi_window_function`
- `sql-case:analytic/analytic_test_basic_window_function`
- `sql-case:analytic/analytic_test_basic_window_function_2`
- `sql-case:analytic/analytic_test_cume_dist_percent_rank`
- `sql-case:analytic/analytic_test_ignore_nulls`
- `sql-case:analytic/analytic_test_leadlag_window_function`
- `sql-case:analytic/analytic_test_minmax_by_window_function`
- `sql-case:analytic/analytic_test_removable_cumulative_process`
- `sql-case:analytic/analytic_test_window_function_half_bounded_streaming`
- `sql-case:analytic/analytic_test_window_function_streaming`
- `sql-case:analytic/analytic_test_window_function_with_join`
- `sql-case:analytic/analytic_test_window_functions_with_complex_types`
- `sql-case:analytic/analytic_test_window_pre_agg_with_rank`
- `sql-case:analytic/analytic_test_window_with_null_child`
- `sql-case:analytic/b9_window_contract`
- `sql-case:analytic/nth_value`
- `sql-case:analytic/ordered_distinct_windows`
- `sql-case:analytic/pattern_basics`
- `sql-case:analytic/pattern_navigation`
- `sql-case:analytic/pattern_output`
- `sql-case:analytic/pattern_paths`
- `sql-case:analytic/ranking_window_topn_correctness`
- `sql-case:analytic/topn_dense_rank_filter_tie_expand`
- `sql-case:analytic/topn_rank_filter_tie_expand`
- `sql-case:analytic/topn_rank_partition_filter_tie_expand`
- `sql-case:analytic/trino_offset_window`
- `sql-case:analytic/window_result_domain_handoff`

**SQL secondary**

- `sql-case:aggregate/agg_test_count_if`
- `sql-case:aggregate/agg_test_min_max_n`
- `sql-case:complex-type/complex_any_value`

**System primary**

- `system-scenario:execution-failure/window-retention` · [definition](../system-test-runner/src/scenarios/execution_failure/window.rs)
- `system-scenario:window/ordered-inputs` · [definition](../system-test-runner/src/scenarios/ordered_window.rs)

### `worker.membership`

Backend registration, placement eligibility, and process replacement

**SQL primary**

- `sql-case:query-lifecycle/be-restart-rejoin`

**System primary**

- `system-scenario:auth-g5/nodes` · [definition](../system-test-runner/src/scenarios/auth_g5/nodes.rs)
- `system-scenario:membership/discovery-iceberg` · [definition](../system-test-runner/src/scenarios/worker_membership.rs)
- `system-scenario:membership/drain-and-replacement` · [definition](../system-test-runner/src/scenarios/worker_membership/drain_and_replacement.rs)
- `system-scenario:membership/duplicate-coordinator-installation` · [definition](../system-test-runner/src/scenarios/worker_membership/node_names.rs)
- `system-scenario:membership/duplicate-worker-installations` · [definition](../system-test-runner/src/scenarios/worker_membership/node_names.rs)
- `system-scenario:membership/live-worker-partition` · [definition](../system-test-runner/src/scenarios/query_lifecycle/worker_partition.rs)
- `system-scenario:membership/remote-shutdown` · [definition](../system-test-runner/src/scenarios/worker_membership/remote_shutdown.rs)
- `system-scenario:membership/remote-shutdown-identity` · [definition](../system-test-runner/src/scenarios/worker_membership/remote_shutdown.rs)
- `system-scenario:membership/remote-shutdown-signal` · [definition](../system-test-runner/src/scenarios/worker_membership/remote_shutdown.rs)
- `system-scenario:membership/required-workers` · [definition](../system-test-runner/src/scenarios/worker_membership/required_workers.rs)
- `system-scenario:membership/self-registration` · [definition](../system-test-runner/src/scenarios/worker_membership.rs)
- `system-scenario:membership/worker-drain-shutdown` · [definition](../system-test-runner/src/scenarios/worker_membership/worker_drain.rs)
- `system-scenario:work-termination/worker-shutdown-pending-cleanup` · [definition](../system-test-runner/src/scenarios/work_termination.rs)

**System secondary**

- `system-scenario:auth-2/mixed-identity` · [definition](../system-test-runner/src/scenarios/auth_sources.rs)
- `system-scenario:auth-g1/connector-identity` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:auth-g1/direct-https` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:auth-g1/insecure` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:auth-g1/query-identity` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)
- `system-scenario:auth-g1/trusted-proxy` · [definition](../system-test-runner/src/scenarios/auth_g1.rs)

### `workload-query`

Result correctness for multi-operator analytical workloads

**SQL primary**

- `sql-case:ssb/q1.1`
- `sql-case:ssb/q1.2`
- `sql-case:ssb/q1.3`
- `sql-case:ssb/q2.1`
- `sql-case:ssb/q2.2`
- `sql-case:ssb/q2.3`
- `sql-case:ssb/q3.1`
- `sql-case:ssb/q3.2`
- `sql-case:ssb/q3.3`
- `sql-case:ssb/q3.4`
- `sql-case:ssb/q4.1`
- `sql-case:ssb/q4.2`
- `sql-case:ssb/q4.3`
- `sql-case:tpc-ds/q1`
- `sql-case:tpc-ds/q10`
- `sql-case:tpc-ds/q11`
- `sql-case:tpc-ds/q12`
- `sql-case:tpc-ds/q13`
- `sql-case:tpc-ds/q14`
- `sql-case:tpc-ds/q15`
- `sql-case:tpc-ds/q16`
- `sql-case:tpc-ds/q17`
- `sql-case:tpc-ds/q18`
- `sql-case:tpc-ds/q19`
- `sql-case:tpc-ds/q2`
- `sql-case:tpc-ds/q20`
- `sql-case:tpc-ds/q21`
- `sql-case:tpc-ds/q22`
- `sql-case:tpc-ds/q23`
- `sql-case:tpc-ds/q24`
- `sql-case:tpc-ds/q25`
- `sql-case:tpc-ds/q26`
- `sql-case:tpc-ds/q27`
- `sql-case:tpc-ds/q28`
- `sql-case:tpc-ds/q29`
- `sql-case:tpc-ds/q3`
- `sql-case:tpc-ds/q30`
- `sql-case:tpc-ds/q31`
- `sql-case:tpc-ds/q32`
- `sql-case:tpc-ds/q33`
- `sql-case:tpc-ds/q34`
- `sql-case:tpc-ds/q35`
- `sql-case:tpc-ds/q36`
- `sql-case:tpc-ds/q37`
- `sql-case:tpc-ds/q38`
- `sql-case:tpc-ds/q39`
- `sql-case:tpc-ds/q4`
- `sql-case:tpc-ds/q40`
- `sql-case:tpc-ds/q41`
- `sql-case:tpc-ds/q42`
- `sql-case:tpc-ds/q43`
- `sql-case:tpc-ds/q44`
- `sql-case:tpc-ds/q45`
- `sql-case:tpc-ds/q46`
- `sql-case:tpc-ds/q47`
- `sql-case:tpc-ds/q48`
- `sql-case:tpc-ds/q49`
- `sql-case:tpc-ds/q5`
- `sql-case:tpc-ds/q50`
- `sql-case:tpc-ds/q51`
- `sql-case:tpc-ds/q52`
- `sql-case:tpc-ds/q53`
- `sql-case:tpc-ds/q54`
- `sql-case:tpc-ds/q55`
- `sql-case:tpc-ds/q56`
- `sql-case:tpc-ds/q57`
- `sql-case:tpc-ds/q58`
- `sql-case:tpc-ds/q59`
- `sql-case:tpc-ds/q6`
- `sql-case:tpc-ds/q60`
- `sql-case:tpc-ds/q61`
- `sql-case:tpc-ds/q62`
- `sql-case:tpc-ds/q63`
- `sql-case:tpc-ds/q64`
- `sql-case:tpc-ds/q65`
- `sql-case:tpc-ds/q66`
- `sql-case:tpc-ds/q67`
- `sql-case:tpc-ds/q68`
- `sql-case:tpc-ds/q69`
- `sql-case:tpc-ds/q7`
- `sql-case:tpc-ds/q70`
- `sql-case:tpc-ds/q71`
- `sql-case:tpc-ds/q72`
- `sql-case:tpc-ds/q73`
- `sql-case:tpc-ds/q74`
- `sql-case:tpc-ds/q75`
- `sql-case:tpc-ds/q76`
- `sql-case:tpc-ds/q77`
- `sql-case:tpc-ds/q78`
- `sql-case:tpc-ds/q79`
- `sql-case:tpc-ds/q8`
- `sql-case:tpc-ds/q80`
- `sql-case:tpc-ds/q81`
- `sql-case:tpc-ds/q82`
- `sql-case:tpc-ds/q83`
- `sql-case:tpc-ds/q84`
- `sql-case:tpc-ds/q85`
- `sql-case:tpc-ds/q86`
- `sql-case:tpc-ds/q87`
- `sql-case:tpc-ds/q88`
- `sql-case:tpc-ds/q89`
- `sql-case:tpc-ds/q9`
- `sql-case:tpc-ds/q90`
- `sql-case:tpc-ds/q91`
- `sql-case:tpc-ds/q92`
- `sql-case:tpc-ds/q93`
- `sql-case:tpc-ds/q94`
- `sql-case:tpc-ds/q95`
- `sql-case:tpc-ds/q96`
- `sql-case:tpc-ds/q97`
- `sql-case:tpc-ds/q98`
- `sql-case:tpc-ds/q99`
- `sql-case:tpc-h/lineitem_calendar_pruning`
- `sql-case:tpc-h/q1`
- `sql-case:tpc-h/q10`
- `sql-case:tpc-h/q11`
- `sql-case:tpc-h/q12`
- `sql-case:tpc-h/q13`
- `sql-case:tpc-h/q14`
- `sql-case:tpc-h/q15`
- `sql-case:tpc-h/q16`
- `sql-case:tpc-h/q17`
- `sql-case:tpc-h/q18`
- `sql-case:tpc-h/q19`
- `sql-case:tpc-h/q2`
- `sql-case:tpc-h/q20`
- `sql-case:tpc-h/q21`
- `sql-case:tpc-h/q22`
- `sql-case:tpc-h/q3`
- `sql-case:tpc-h/q4`
- `sql-case:tpc-h/q5`
- `sql-case:tpc-h/q6`
- `sql-case:tpc-h/q7`
- `sql-case:tpc-h/q8`
- `sql-case:tpc-h/q9`
<!-- functional-catalog-map:end -->
