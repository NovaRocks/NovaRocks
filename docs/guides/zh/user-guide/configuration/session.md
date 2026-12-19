# Session 属性索引

[配置说明](README.md) · 由 `tools/ci/docs-reference.sh write` 生成。

公开基准值来自默认配置。部署和执行节点可以决定实际默认值，— 表示没有可公开的固定值。不列隐藏属性或用户会话覆盖。Iceberg 属性需加实际 Catalog 名，例如 `lake.incremental_refresh_enabled`。

## 系统

| 属性 | 类型 | 支持情况 | 公开基准值 | 来源 | 说明 |
|---|---|---|---|---|---|
| `adaptive_filter_reordering_enabled` | boolean | 无执行效果 | — | 内置 | Reorder conjunctive/disjunctive filter terms at runtime based on observed selectivity and performance. Accepted without execution effect |
| `adaptive_partial_aggregation_enabled` | boolean | 无执行效果 | — | 内置 | When enabled, partial aggregation might be adaptively turned off when it does not provide any performance gain. Accepted without execution effect |
| `adaptive_partial_aggregation_unique_rows_ratio_threshold` | double | 无执行效果 | — | 内置 | Ratio between aggregation output and input rows above which partial aggregation might be adaptively turned off. Accepted without execution effect |
| `aggregation_operator_unspill_memory_limit` | varchar | 不支持 | — | 内置 | How much memory should be allocated per aggregation operator in unspilling process. Unsupported: this Trino resource limit or admission policy is unavailable |
| `collect_plan_statistics_for_all_queries` | boolean | 无执行效果 | — | 内置 | Collect plan statistics for non-EXPLAIN queries. Accepted without execution effect |
| `colocated_join` | boolean | 无执行效果 | — | 内置 | Use a colocated join when possible. Accepted without execution effect |
| `columnar_filter_evaluation_enabled` | boolean | 无执行效果 | — | 内置 | Enables columnar evaluation of filters. Accepted without execution effect |
| `default_filter_factor_enabled` | boolean | 无执行效果 | — | 内置 | use a default filter factor for unknown filters in a filter node. Accepted without execution effect |
| `determine_partition_count_for_write_enabled` | boolean | 无执行效果 | — | 内置 | Determine the number of partitions based on amount of data read and processed by the query for write queries. Accepted without execution effect |
| `dictionary_aggregation` | boolean | 无执行效果 | — | 内置 | Enable optimization for aggregations on dictionaries. Accepted without execution effect |
| `direct_trino_client_fault_tolerant_execution_enabled` | boolean | 不支持 | — | 内置 | Allow DirectTrinoClient to consume results of queries running under fault-tolerant execution; when disabled such queries are forced to retry_policy=NONE. Unsupported: this Trino execution or retry mode is unavailable |
| `distinct_aggregations_strategy` | varchar | 无执行效果 | — | 内置 | Strategy to use for distinct aggregations.. Possible values: [SINGLE_STEP, MARK_DISTINCT, PRE_AGGREGATE, SPLIT_TO_SUBQUERIES, AUTOMATIC]. Accepted without execution effect |
| `distributed_sort` | boolean | 无执行效果 | — | 内置 | Parallelize sort across multiple nodes. Accepted without execution effect |
| `dynamic_row_filtering_selectivity_threshold` | double | 无执行效果 | — | 内置 | Avoid using dynamic row filters when fraction of rows selected is above threshold. Accepted without execution effect |
| [`enable_dynamic_filtering`](lookup.md#enable_dynamic_filtering) | boolean | 生效 | `true` | 部署 `enable-dynamic-filtering` | Enable dynamic filtering for joins |
| `enable_dynamic_row_filtering` | boolean | 无执行效果 | — | 内置 | Enable fine-grained filtering of rows in the scan operator using dynamic filters. Accepted without execution effect |
| `enable_intermediate_aggregations` | boolean | 无执行效果 | — | 内置 | Enable the use of intermediate aggregations. Accepted without execution effect |
| `enable_stats_calculator` | boolean | 无执行效果 | — | 内置 | Enable statistics calculator. Accepted without execution effect |
| `exchange_compression_codec` | varchar | 无执行效果 | — | 内置 | Compression codec used for data in exchanges, supports NONE, LZ4, ZSTD. Possible values: [NONE, LZ4, ZSTD]. Accepted without execution effect |
| `execution_policy` | varchar | 无执行效果 | — | 内置 | Policy used for scheduling query tasks. Accepted without execution effect |
| `fault_tolerant_execution_adaptive_join_reordering_enabled` | boolean | 无执行效果 | — | 内置 | Reorder partitioned join based on run time stats in fault tolerant execution. Accepted without execution effect |
| `fault_tolerant_execution_adaptive_query_planning_enabled` | boolean | 无执行效果 | — | 内置 | Enable adaptive query planning for the fault tolerant execution. Accepted without execution effect |
| `filter_and_project_min_output_page_row_count` | integer | 无执行效果 | — | 内置 | Experimental: Minimum output page row count for filter and project operators. Accepted without execution effect |
| `filter_and_project_min_output_page_size` | varchar | 无执行效果 | — | 内置 | Experimental: Minimum output page size for filter and project operators. Accepted without execution effect |
| `filter_conjunction_independence_factor` | double | 无执行效果 | — | 内置 | Scales the strength of independence assumption for selectivity estimates of the conjunction of multiple filters. Accepted without execution effect |
| `force_spilling_join` | boolean | 不支持 | — | 内置 | Force the usage of spliing join operator in favor of the non-spilling one, even if spill is not enabled. Unsupported: this Trino execution or retry mode is unavailable |
| `hide_inaccessible_columns` | boolean | 不支持 | — | 内置 | When enabled non-accessible columns are silently filtered from results from SELECT * statements. Unsupported: the requested Trino security policy is unavailable |
| `ignore_downstream_preferences` | boolean | 无执行效果 | — | 内置 | Ignore Parent's PreferredProperties in AddExchange optimizer. Accepted without execution effect |
| `ignore_stats_calculator_failures` | boolean | 无执行效果 | — | 内置 | Ignore statistics calculator failures. Accepted without execution effect |
| `incremental_hash_array_load_factor_enabled` | boolean | 无执行效果 | — | 内置 | Use smaller load factor for small hash arrays in order to improve performance. Accepted without execution effect |
| `initial_splits_per_node` | integer | 无执行效果 | — | 内置 | The number of splits each node will run per task, initially. Accepted without execution effect |
| `iterative_optimizer_timeout` | varchar | 不支持 | — | 内置 | Timeout for plan optimization in iterative optimizer. Unsupported: this Trino resource limit or admission policy is unavailable |
| `join_distribution_type` | varchar | 无执行效果 | — | 内置 | Join distribution type. Possible values: [BROADCAST, PARTITIONED, AUTOMATIC]. Accepted without execution effect |
| `join_max_broadcast_table_size` | varchar | 无执行效果 | — | 内置 | Maximum estimated size of a table that can be broadcast when using automatic join type selection. Accepted without execution effect |
| `join_multi_clause_independence_factor` | double | 无执行效果 | — | 内置 | Scales the strength of independence assumption for selectivity estimates of multi-clause joins. Accepted without execution effect |
| `join_partitioned_build_min_row_count` | bigint | 无执行效果 | — | 内置 | Minimum number of join build side rows required to use partitioned join lookup. Accepted without execution effect |
| `join_reordering_strategy` | varchar | 无执行效果 | — | 内置 | Join reordering strategy. Possible values: [NONE, ELIMINATE_CROSS_JOINS, AUTOMATIC]. Accepted without execution effect |
| `mark_distinct_strategy` | varchar | 无执行效果 | — | 内置 | Deprecated. Strategy to use for distinct aggregations.. Possible values: [NONE, ALWAYS, AUTOMATIC]. Accepted without execution effect |
| `max_drivers_per_task` | integer | 无执行效果 | — | 内置 | Maximum number of drivers per task. Accepted without execution effect |
| `max_hash_partition_count` | integer | 无执行效果 | — | 内置 | Maximum number of partitions for distributed joins and aggregations. Accepted without execution effect |
| `max_partial_top_n_memory` | varchar | 无执行效果 | — | 内置 | Max memory size for partial Top N aggregations. This can be turned off by setting it with '0'. Accepted without execution effect |
| [`max_recursion_depth`](session-usage.md#max_recursion_depth) | integer | 生效 | `10` | 部署 `max-recursion-depth` | Maximum recursive CTE expansion depth |
| `max_reordered_joins` | integer | 无执行效果 | — | 内置 | The maximum number of joins to reorder as one group in cost-based join reordering. Accepted without execution effect |
| `max_tasks_waiting_for_execution_per_query` | integer | 无执行效果 | — | 内置 | Maximum number of tasks waiting to be scheduled per query. Split enumeration is paused by the scheduler when this threshold is crossed. Accepted without execution effect |
| `max_tasks_waiting_for_node_per_query` | integer | 无执行效果 | — | 内置 | Maximum possible number of tasks waiting for node allocation per query before scheduling of new tasks is paused. Accepted without execution effect |
| `max_unacknowledged_splits_per_task` | integer | 无执行效果 | — | 内置 | Maximum number of leaf splits awaiting delivery to a given task. Accepted without execution effect |
| `max_writer_task_count` | integer | 无执行效果 | — | 内置 | Maximum number of tasks that will participate in writing data. Accepted without execution effect |
| `merge_project_with_values` | boolean | 无执行效果 | — | 内置 | Inline project expressions into values. Accepted without execution effect |
| `min_hash_partition_count` | integer | 无执行效果 | — | 内置 | Minimum number of partitions for distributed joins and aggregations. Accepted without execution effect |
| `min_hash_partition_count_for_write` | integer | 无执行效果 | — | 内置 | Minimum number of partitions for distributed joins and aggregations in write queries. Accepted without execution effect |
| `min_input_rows_per_task` | bigint | 无执行效果 | — | 内置 | Minimum input rows required per task. This will help optimizer determine hash partition count for joins and aggregations. Accepted without execution effect |
| `min_input_size_per_task` | varchar | 无执行效果 | — | 内置 | Minimum input data size required per task. This will help optimizer determine hash partition count for joins and aggregations. Accepted without execution effect |
| `non_estimatable_predicate_approximation_enabled` | boolean | 无执行效果 | — | 内置 | Approximate the cost of filters which cannot be accurately estimated even with complete statistics. Accepted without execution effect |
| [`novarocks_cbo_broadcast_backend_count`](session-usage.md#novarocks_cbo_broadcast_backend_count) | double | 生效 | — | 内置 | Override broadcast backend count; absent uses the frozen topology |
| [`novarocks_cbo_broadcast_node_mem_budget_bytes`](session-usage.md#novarocks_cbo_broadcast_node_mem_budget_bytes) | double | 生效 | — | 内置 | Override per-node broadcast memory; absent uses the original resource profile |
| [`novarocks_cbo_enable_dp_join_reorder`](session-usage.md#novarocks_cbo_enable_dp_join_reorder) | boolean | 生效 | `true` | 内置 | Enable dynamic programming join reordering |
| [`novarocks_cbo_enable_greedy_join_reorder`](session-usage.md#novarocks_cbo_enable_greedy_join_reorder) | boolean | 生效 | `true` | 内置 | Enable greedy join reordering |
| [`novarocks_cbo_max_reorder_node`](session-usage.md#novarocks_cbo_max_reorder_node) | bigint | 生效 | `50` | 内置 | Maximum join count to reorder |
| [`novarocks_cbo_max_reorder_node_use_dp`](session-usage.md#novarocks_cbo_max_reorder_node_use_dp) | bigint | 生效 | `10` | 内置 | Maximum join count for dynamic programming reordering |
| [`novarocks_cbo_max_reorder_node_use_exhaustive`](session-usage.md#novarocks_cbo_max_reorder_node_use_exhaustive) | bigint | 生效 | `4` | 内置 | Maximum join count for exhaustive reordering |
| [`novarocks_cbo_max_reorder_node_use_greedy`](session-usage.md#novarocks_cbo_max_reorder_node_use_greedy) | bigint | 生效 | `16` | 内置 | Maximum join count for greedy reordering |
| [`novarocks_disable_optimizer_rules`](session-usage.md#novarocks_disable_optimizer_rules) | varchar | 生效 | 空字符串 | 内置 | Comma-separated optimizer rules to disable |
| [`novarocks_enable_cbo_table_prune`](session-usage.md#novarocks_enable_cbo_table_prune) | boolean | 生效 | `false` | 内置 | Prune tables during cost optimization |
| [`novarocks_enable_common_subexpr_reuse`](session-usage.md#novarocks_enable_common_subexpr_reuse) | boolean | 生效 | `true` | 内置 | Reuse common subexpressions |
| [`novarocks_enable_connector_static_predicate_pushdown`](session-usage.md#novarocks_enable_connector_static_predicate_pushdown) | boolean | 生效 | `true` | 内置 | Offer static predicates to connectors |
| [`novarocks_enable_eliminate_agg`](session-usage.md#novarocks_enable_eliminate_agg) | boolean | 生效 | `false` | 内置 | Eliminate redundant aggregation |
| [`novarocks_enable_global_runtime_filter_cross_exchange`](session-usage.md#novarocks_enable_global_runtime_filter_cross_exchange) | boolean | 生效 | `true` | 内置 | Place runtime filters across exchange boundaries |
| [`novarocks_enable_materialized_view_rewrite`](session-usage.md#novarocks_enable_materialized_view_rewrite) | boolean | 生效 | `true` | 内置 | Enable transparent materialized view rewrite |
| [`novarocks_enable_populate_datacache`](session-usage.md#novarocks_enable_populate_datacache) | boolean | 生效 | `true` | 内置 | Populate the scan data cache |
| [`novarocks_enable_query_rewrite_table_prune`](session-usage.md#novarocks_enable_query_rewrite_table_prune) | boolean | 生效 | `false` | 内置 | Prune tables during query rewrite |
| [`novarocks_enable_scan_datacache`](session-usage.md#novarocks_enable_scan_datacache) | boolean | 生效 | `true` | 内置 | Read from the scan data cache |
| [`novarocks_enable_table_prune_on_update`](session-usage.md#novarocks_enable_table_prune_on_update) | boolean | 生效 | `false` | 内置 | Prune tables during UPDATE planning |
| [`novarocks_enable_ukfk_opt`](session-usage.md#novarocks_enable_ukfk_opt) | boolean | 生效 | `false` | 内置 | Use unique and foreign key optimization |
| [`novarocks_explain_detail`](session-usage.md#novarocks_explain_detail) | varchar | 生效 | `NORMAL` | 内置 | Plan detail used by EXPLAIN |
| [`novarocks_global_runtime_filter_build_max_size`](session-usage.md#novarocks_global_runtime_filter_build_max_size) | bigint | 生效 | `67108864` | 内置 | Runtime filter build maximum size in bytes |
| [`novarocks_global_runtime_filter_build_min_size`](session-usage.md#novarocks_global_runtime_filter_build_min_size) | bigint | 生效 | `131072` | 内置 | Runtime filter build minimum size in bytes |
| [`novarocks_global_runtime_filter_probe_min_selectivity`](session-usage.md#novarocks_global_runtime_filter_probe_min_selectivity) | double | 生效 | `0.5` | 内置 | Runtime filter minimum probe selectivity |
| [`novarocks_global_runtime_filter_probe_min_size`](session-usage.md#novarocks_global_runtime_filter_probe_min_size) | bigint | 生效 | `102400` | 内置 | Runtime filter probe minimum size in bytes |
| [`novarocks_global_runtime_filter_wait_timeout`](session-usage.md#novarocks_global_runtime_filter_wait_timeout) | integer | 生效 | — | 内置 | Global runtime filter wait in milliseconds |
| [`novarocks_pipeline_dop`](session-usage.md#novarocks_pipeline_dop) | integer | 生效 | — | 内置 | Pipeline parallelism; non-positive values select automatic parallelism |
| [`novarocks_runtime_filter_scan_wait_time`](session-usage.md#novarocks_runtime_filter_scan_wait_time) | bigint | 生效 | — | 内置 | Runtime filter scan wait in milliseconds |
| [`novarocks_sql_mode`](session-usage.md#novarocks_sql_mode) | varchar | 生效 | `32` | 内置 | SQL semantic modes |
| `optimize_duplicate_insensitive_joins` | boolean | 无执行效果 | — | 内置 | Optimize duplicate insensitive joins. Accepted without execution effect |
| `optimize_metadata_queries` | boolean | 不支持 | — | 内置 | Enable optimization for metadata queries. Unsupported: the requested SQL behavior is unavailable |
| `optimize_top_n_ranking` | boolean | 无执行效果 | — | 内置 | Use top N ranking optimization. Accepted without execution effect |
| `pre_aggregate_case_aggregations_enabled` | boolean | 无执行效果 | — | 内置 | Pre-aggregate rows before GROUP BY with multiple CASE aggregations on same column. Accepted without execution effect |
| `predicate_pushdown_use_table_properties` | boolean | 无执行效果 | — | 内置 | Use table properties in predicate pushdown. Accepted without execution effect |
| `prefer_partial_aggregation` | boolean | 无执行效果 | — | 内置 | Prefer splitting aggregations into partial and final stages. Accepted without execution effect |
| `push_aggregation_through_outer_join` | boolean | 无执行效果 | — | 内置 | Allow pushing aggregations below joins. Accepted without execution effect |
| `push_filter_into_values_max_row_count` | integer | 无执行效果 | — | 内置 | Maximum number of rows in values for which filter is pushed down into values. Accepted without execution effect |
| `push_partial_aggregation_through_join` | boolean | 无执行效果 | — | 内置 | Push partial aggregations below joins. Accepted without execution effect |
| `push_table_write_through_union` | boolean | 无执行效果 | — | 内置 | Parallelize writes when using UNION ALL in queries that write data. Accepted without execution effect |
| `query_max_cpu_time` | varchar | 不支持 | — | 内置 | Maximum CPU time of a query. Unsupported: this Trino resource limit or admission policy is unavailable |
| `query_max_execution_time` | varchar | 不支持 | — | 内置 | Maximum execution time of a query. Unsupported: this Trino resource limit or admission policy is unavailable |
| `query_max_planning_time` | varchar | 不支持 | — | 内置 | Maximum planning time of a query. Unsupported: this Trino resource limit or admission policy is unavailable |
| [`query_max_run_time`](session-usage.md#query_max_run_time) | varchar | 生效 | `100.00d` | 部署 `query.max-run-time` | Maximum run time of a query, including queueing |
| `query_max_scan_physical_bytes` | varchar | 不支持 | — | 内置 | Maximum scan physical bytes of a query. Unsupported: this Trino resource limit or admission policy is unavailable |
| `query_max_write_physical_size` | varchar | 不支持 | — | 内置 | Maximum write physical size of a query. Unsupported: this Trino resource limit or admission policy is unavailable |
| `query_priority` | integer | 不支持 | — | 内置 | The priority of queries. Larger numbers are higher priority. Unsupported: this Trino resource limit or admission policy is unavailable |
| `query_retry_attempts` | integer | 不支持 | — | 内置 | Maximum number of query retry attempts. Unsupported: this Trino execution or retry mode is unavailable |
| `redistribute_writes` | boolean | 无执行效果 | — | 内置 | Force parallel distributed writes. Accepted without execution effect |
| `remote_task_adaptive_update_request_size_enabled` | boolean | 无执行效果 | — | 内置 | Experimental: Enable adaptive adjustment for size of remote task update request. Accepted without execution effect |
| `remote_task_guaranteed_splits_per_request` | integer | 无执行效果 | — | 内置 | Guaranteed splits per remote task request. Accepted without execution effect |
| `remote_task_max_request_size` | varchar | 无执行效果 | — | 内置 | Experimental: Max size of remote task update request. Accepted without execution effect |
| `remote_task_request_size_headroom` | varchar | 无执行效果 | — | 内置 | Experimental: Headroom for size of remote task update request. Accepted without execution effect |
| `required_workers_count` | integer | 不支持 | — | 内置 | Minimum number of active workers that must be available before the query will start. Unsupported: this Trino resource limit or admission policy is unavailable |
| `required_workers_max_wait_time` | varchar | 不支持 | — | 内置 | Maximum time to wait for minimum number of workers before the query is failed. Unsupported: this Trino resource limit or admission policy is unavailable |
| [`resource_overcommit`](session-usage.md#resource_overcommit) | boolean | 受限 | `false` | 内置 | Use resources which are not guaranteed to be available to the query. Restricted: the requested resource overcommit mode is unavailable |
| `retry_delay_scale_factor` | double | 不支持 | — | 内置 | Maximum delay before initiating a retry attempt. Delay increases exponentially for each subsequent attempt starting from 'retry_initial_delay'. Unsupported: this Trino execution or retry mode is unavailable |
| `retry_initial_delay` | varchar | 不支持 | — | 内置 | Initial delay before initiating a retry attempt. Delay increases exponentially for each subsequent attempt up to 'retry_max_delay'. Unsupported: this Trino execution or retry mode is unavailable |
| `retry_max_delay` | varchar | 不支持 | — | 内置 | Maximum delay before initiating a retry attempt. Delay increases exponentially for each subsequent attempt starting from 'retry_initial_delay'. Unsupported: this Trino execution or retry mode is unavailable |
| `rewrite_filtering_semi_join_to_inner_join` | boolean | 无执行效果 | — | 内置 | Rewrite semi join in filtering context to inner join. Accepted without execution effect |
| `scale_writers` | boolean | 无执行效果 | — | 内置 | Scale out writers based on throughput (use minimum necessary). Accepted without execution effect |
| `skip_redundant_sort` | boolean | 无执行效果 | — | 内置 | Skip redundant sort operations. Accepted without execution effect |
| `spatial_join` | boolean | 无执行效果 | — | 内置 | Use spatial index for spatial join when possible. Accepted without execution effect |
| `spatial_partitioning_table_name` | varchar | 无执行效果 | — | 内置 | Name of the table containing spatial partitioning scheme. Accepted without execution effect |
| `spill_enabled` | boolean | 不支持 | — | 内置 | Enable spilling. Unsupported: this Trino execution or retry mode is unavailable |
| `split_concurrency_adjustment_interval` | varchar | 无执行效果 | — | 内置 | Experimental: Interval between changes to the number of concurrent splits per node. Accepted without execution effect |
| [`spooling_enabled`](session-usage.md#spooling_enabled) | boolean | 受限 | `false` | 内置 | Enable client spooling protocol. Restricted: the Trino spooling protocol is unavailable |
| `spooling_unsupported_warning` | boolean | 不支持 | — | 内置 | Generate warning when client lacks support for spooling protocol. Unsupported: the requested Trino client protocol is unavailable |
| `statistics_precalculation_for_pushdown_enabled` | boolean | 无执行效果 | — | 内置 | Enable statistics precalculation for pushdown. Accepted without execution effect |
| `table_scan_node_partitioning_min_bucket_to_task_ratio` | double | 无执行效果 | — | 内置 | Min table scan bucket to task ratio for which plan will be adopted to node pre-partitioned tables. Accepted without execution effect |
| `task_concurrency` | integer | 无执行效果 | — | 内置 | Default number of local parallel jobs per worker. Accepted without execution effect |
| `task_max_writer_count` | integer | 无执行效果 | — | 内置 | Maximum number of local parallel table writers per task when either task writer scaling or preferred partitioning is used. Accepted without execution effect |
| `task_min_writer_count` | integer | 无执行效果 | — | 内置 | Minimum number of local parallel table writers per task when preferred partitioning and task writer scaling are not used. Accepted without execution effect |
| `task_retry_attempts_per_task` | integer | 不支持 | — | 内置 | Maximum number of task retry attempts per single task. Unsupported: this Trino execution or retry mode is unavailable |
| `task_scale_writers_enabled` | boolean | 无执行效果 | — | 内置 | Scale the number of concurrent table writers per task based on throughput. Accepted without execution effect |
| `task_scale_writers_max_writer_memory_percentage` | double | 无执行效果 | — | 内置 | Maximum percentage of memory per node that can be used by concurrent writers within a task before stopping writer scaling. Accepted without execution effect |
| `task_share_index_loading` | boolean | 无执行效果 | — | 内置 | Share index join lookups and caching within a task. Accepted without execution effect |
| `use_cost_based_partitioning` | boolean | 无执行效果 | — | 内置 | When enabled the cost based optimizer is used to determine if repartitioning the output of an already partitioned stage is necessary. Accepted without execution effect |
| `use_exact_partitioning` | boolean | 无执行效果 | — | 内置 | When enabled this forces data repartitioning unless the partitioning of upstream stage matches exactly what downstream stage expects. Accepted without execution effect |
| `use_legacy_window_filter_pushdown` | boolean | 无执行效果 | — | 内置 | Use legacy window filter pushdown optimizer. Accepted without execution effect |
| `use_preferred_write_partitioning` | boolean | 无执行效果 | — | 内置 | Use preferred write partitioning. Accepted without execution effect |
| `use_table_scan_node_partitioning` | boolean | 无执行效果 | — | 内置 | Adapt plan to node pre-partitioned tables. Accepted without execution effect |
| `writer_scaling_min_data_processed` | varchar | 无执行效果 | — | 内置 | Minimum amount of uncompressed output data processed by writers before writer scaling can happen. Accepted without execution effect |

## Iceberg

| 属性 | 类型 | 支持情况 | 公开基准值 | 来源 | 说明 |
|---|---|---|---|---|---|
| `bucket_execution_enabled` | boolean | 无执行效果 | — | 内置 | Enable bucket-aware execution: use physical bucketing information to optimize queries. Accepted without execution effect |
| `collect_extended_statistics_on_write` | boolean | 不支持 | — | 内置 | Collect extended statistics during writes. Unsupported: the requested persisted Iceberg behavior is unavailable |
| `dynamic_filtering_wait_timeout` | varchar | 无执行效果 | — | 内置 | Duration to wait for completion of dynamic filters during split generation. Accepted without execution effect |
| [`expire_snapshots_min_retention`](session-usage.md#expire_snapshots_min_retention) | varchar | 生效 | `7.00d` | 部署 `iceberg.expire-snapshots.min-retention` | Minimum retention for expiring Iceberg snapshots |
| `idle_writer_min_file_size` | varchar | 无执行效果 | — | 内置 | Minimum data written by a single partition writer before it can be consider as 'idle' and could be closed by the engine. Accepted without execution effect |
| [`incremental_refresh_enabled`](session-usage.md#incremental_refresh_enabled) | boolean | 生效 | `true` | 部署 `iceberg.incremental-refresh-enabled` | Enable incremental refresh for materialized views when possible |
| [`max_partitions_per_writer`](session-usage.md#max_partitions_per_writer) | integer | 生效 | `100` | 部署 `iceberg.max-partitions-per-writer` | Maximum open Iceberg partition writers per driver |
| `merge_manifests_on_write` | boolean | 不支持 | — | 内置 | Compact manifest files when performing write operations. Unsupported: the requested persisted Iceberg behavior is unavailable |
| `minimum_assigned_split_weight` | double | 无执行效果 | — | 内置 | Minimum assigned split weight. Accepted without execution effect |
| `orc_bloom_filters_enabled` | boolean | 无执行效果 | — | 内置 | ORC: Enable bloom filters for predicate pushdown. Accepted without execution effect |
| `orc_lazy_read_small_ranges` | boolean | 无执行效果 | — | 内置 | Experimental: ORC: Read small file segments lazily. Accepted without execution effect |
| `orc_max_buffer_size` | varchar | 无执行效果 | — | 内置 | ORC: Maximum size of a single read. Accepted without execution effect |
| `orc_max_merge_distance` | varchar | 无执行效果 | — | 内置 | ORC: Maximum size of gap between two reads to merge into a single read. Accepted without execution effect |
| `orc_max_read_block_size` | varchar | 无执行效果 | — | 内置 | ORC: Soft max size of Trino blocks produced by ORC reader. Accepted without execution effect |
| `orc_nested_lazy_enabled` | boolean | 无执行效果 | — | 内置 | Experimental: ORC: Lazily read nested data. Accepted without execution effect |
| `orc_stream_buffer_size` | varchar | 无执行效果 | — | 内置 | ORC: Size of buffer for streaming reads. Accepted without execution effect |
| `orc_string_statistics_limit` | varchar | 不支持 | — | 内置 | ORC: Maximum size of string statistics; drop if exceeding. Unsupported: the requested persisted Iceberg behavior is unavailable |
| `orc_tiny_stripe_threshold` | varchar | 无执行效果 | — | 内置 | ORC: Threshold below which an ORC stripe or file will read in its entirety. Accepted without execution effect |
| `orc_writer_max_dictionary_memory` | varchar | 不支持 | — | 内置 | ORC: Max dictionary memory. Unsupported: the requested persisted Iceberg behavior is unavailable |
| `orc_writer_max_row_group_rows` | integer | 不支持 | — | 内置 | ORC: Max number of rows in a row group. Unsupported: the requested persisted Iceberg behavior is unavailable |
| `orc_writer_max_stripe_rows` | integer | 不支持 | — | 内置 | ORC: Max stripe row count. Unsupported: the requested persisted Iceberg behavior is unavailable |
| `orc_writer_max_stripe_size` | varchar | 不支持 | — | 内置 | ORC: Max stripe size. Unsupported: the requested persisted Iceberg behavior is unavailable |
| `orc_writer_min_stripe_size` | varchar | 不支持 | — | 内置 | ORC: Min stripe size. Unsupported: the requested persisted Iceberg behavior is unavailable |
| `orc_writer_validate_mode` | varchar | 不支持 | — | 内置 | ORC: Level of detail in ORC validation. Possible values: [HASHED, DETAILED, BOTH]. Unsupported: the requested SQL behavior is unavailable |
| `orc_writer_validate_percentage` | double | 不支持 | — | 内置 | ORC: Percentage of written files to validate by re-reading them. Unsupported: the requested SQL behavior is unavailable |
| `parquet_ignore_statistics` | boolean | 不支持 | — | 内置 | Ignore statistics from Parquet to allow querying files with corrupted or incorrect statistics. Unsupported: the requested SQL behavior is unavailable |
| [`parquet_max_read_block_row_count`](session-usage.md#parquet_max_read_block_row_count) | integer | 生效 | `8192` | 部署 `parquet.max-read-block-row-count` | Parquet: Maximum number of rows read in a batch |
| [`parquet_max_read_block_size`](session-usage.md#parquet_max_read_block_size) | varchar | 生效 | `16MB` | 部署 `parquet.max-read-block-size` | Parquet: Maximum size of a block to read |
| `parquet_small_file_threshold` | varchar | 无执行效果 | — | 内置 | Parquet: Size below which a parquet file will be read entirely. Accepted without execution effect |
| `parquet_use_bloom_filter` | boolean | 无执行效果 | — | 内置 | Use Parquet Bloom filters. Accepted without execution effect |
| [`parquet_use_column_index`](session-usage.md#parquet_use_column_index) | boolean | 生效 | — | 执行节点 `parquet.use-column-index` | Use Parquet column index; default determined by the execution node |
| `parquet_vectorized_decoding_enabled` | boolean | 无执行效果 | — | 内置 | Enable using Java Vector API for faster decoding of parquet files. Accepted without execution effect |
| `parquet_writer_batch_size` | integer | 不支持 | — | 内置 | Parquet: Maximum number of rows passed to the writer in each batch. Unsupported: the requested persisted Iceberg behavior is unavailable |
| `parquet_writer_delta_length_byte_array_encoding_enabled` | boolean | 不支持 | — | 内置 | Parquet: Use DELTA_LENGTH_BYTE_ARRAY encoding for binary and string columns. Unsupported: the requested persisted Iceberg behavior is unavailable |
| `parquet_writer_page_size` | varchar | 不支持 | — | 内置 | Parquet: Writer page size. Unsupported: the requested persisted Iceberg behavior is unavailable |
| `parquet_writer_page_value_count` | integer | 不支持 | — | 内置 | Parquet: Writer page row count. Unsupported: the requested persisted Iceberg behavior is unavailable |
| `parquet_writer_row_group_max_row_count` | integer | 不支持 | — | 内置 | Parquet: The maximum row count of row groups created by the Parquet writer. Unsupported: the requested persisted Iceberg behavior is unavailable |
| `plaintext_files_allowed_for_encrypted_tables` | boolean | 不支持 | — | 内置 | Allow reading unencrypted files in tables with encryption enabled. Unsupported: the requested Trino security policy is unavailable |
| `projection_pushdown_enabled` | boolean | 无执行效果 | — | 内置 | Read only required fields from a row type. Accepted without execution effect |
| [`query_partition_filter_required`](session-usage.md#query_partition_filter_required) | boolean | 受限 | `false` | 内置 | Require filter on partition column. Restricted: required partition filtering is unavailable |
| [`query_partition_filter_required_schemas`](session-usage.md#query_partition_filter_required_schemas) | array(varchar) | 受限 | `[]` | 内置 | List of schemas for which filter on partition column is enforced. Restricted: schema-scoped partition filter enforcement is unavailable |
| [`remove_orphan_files_min_retention`](session-usage.md#remove_orphan_files_min_retention) | varchar | 生效 | `7.00d` | 部署 `iceberg.remove-orphan-files.min-retention` | Minimum retention for removing Iceberg orphan files |
| `sorted_writing_enabled` | boolean | 不支持 | — | 内置 | Enable sorted writing to tables with a specified sort order. Unsupported: the requested persisted Iceberg behavior is unavailable |
| `statistics_enabled` | boolean | 无执行效果 | — | 内置 | Expose table statistics. Accepted without execution effect |
| `use_file_size_from_metadata` | boolean | 无执行效果 | — | 内置 | Use file size stored in Iceberg metadata. Accepted without execution effect |
