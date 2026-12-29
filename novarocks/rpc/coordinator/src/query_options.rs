// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Project resolved execution settings once at the RPC boundary.
use novarocks_execution_types::query_options::QueryOptions;
use novarocks_proto::novarocks as wire;
/// FE-owned execution settings are projected into the generated RPC
/// carrier at the fragment submission boundary. The protocol representation
/// deliberately does not own runtime defaults or execution types.
pub fn encode_query_options(src: &QueryOptions) -> wire::QueryOptions {
    wire::QueryOptions {
        query_max_run_time_ms: src.query_max_run_time_ms,
        enable_profile: src.enable_profile,
        task_concurrency: src.task_concurrency,
        max_drivers_per_task: src.max_drivers_per_task,
        query_memory_limit_per_node_bytes: src.query_memory_limit_per_node_bytes,
        runtime_filter_scan_wait_time_ms: src.runtime_filter_scan_wait_time_ms,
        runtime_filter_wait_timeout_ms: src.runtime_filter_wait_timeout_ms,

        enable_scan_datacache: src.cache.enable_scan_datacache,
        enable_populate_datacache: src.cache.enable_populate_datacache,
        enable_datacache_async_populate_mode: src.cache.enable_datacache_async_populate_mode,
        enable_datacache_io_adaptor: src.cache.enable_datacache_io_adaptor,
        enable_cache_select: src.cache.enable_cache_select,
        datacache_evict_probability: src.cache.datacache_evict_probability,
        datacache_priority: src.cache.datacache_priority.unwrap_or_default(),
        datacache_ttl_seconds: src.cache.datacache_ttl_seconds.unwrap_or_default(),
        datacache_sharing_work_period: src.cache.datacache_sharing_work_period.unwrap_or_default(),
        runtime_profile_report_interval: src.runtime_profile_report_interval.unwrap_or_default(),
        enable_join_runtime_bitset_filter: src.enable_join_runtime_bitset_filter,
        global_runtime_filter_build_max_size: src
            .global_runtime_filter_build_max_size
            .unwrap_or_default(),
        orc_use_column_names: src.orc_use_column_names,
        enable_file_metacache: src.enable_file_metacache,
        enable_file_pagecache: src.enable_file_pagecache,
    }
}

#[cfg(test)]
mod tests {
    /// Query-wide options travel once, in the establish that creates a context;
    /// a task carries only its own width. The projection must keep every option
    /// the RPC runtime consumes.
    #[test]
    fn query_options_encoder_maps_every_query_wide_option() {
        let query_options = novarocks_execution_types::query_options::QueryOptions {
            query_max_run_time_ms: Some(60_000),
            enable_profile: true,
            runtime_profile_report_interval: Some(7),
            task_concurrency: Some(8),
            query_memory_limit_per_node_bytes: Some(1 << 20),
            runtime_filter_scan_wait_time_ms: Some(250),
            runtime_filter_wait_timeout_ms: Some(5_000),

            enable_join_runtime_bitset_filter: Some(false),
            global_runtime_filter_build_max_size: Some(1 << 19),
            cache: novarocks_execution_types::query_options::QueryCacheOptions {
                enable_scan_datacache: true,
                enable_populate_datacache: true,
                enable_datacache_async_populate_mode: true,
                enable_datacache_io_adaptor: true,
                enable_cache_select: true,
                datacache_evict_probability: Some(75),
                datacache_priority: Some(2),
                datacache_ttl_seconds: Some(3600),
                datacache_sharing_work_period: Some(10),
            },
            ..Default::default()
        };
        let opts = super::encode_query_options(&query_options);
        assert_eq!(opts.query_max_run_time_ms, Some(60_000));
        assert_eq!(opts.runtime_profile_report_interval, 7);
        assert_eq!(opts.task_concurrency, Some(8));
        assert_eq!(opts.query_memory_limit_per_node_bytes, Some(1 << 20));
        assert_eq!(opts.runtime_filter_wait_timeout_ms, Some(5_000));
        assert!(opts.enable_scan_datacache);
        assert_eq!(opts.datacache_evict_probability, Some(75));
        assert_eq!(opts.datacache_sharing_work_period, 10);
        assert_eq!(opts.enable_join_runtime_bitset_filter, Some(false));
        assert_eq!(opts.global_runtime_filter_build_max_size, 1 << 19);
    }
}
