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

//! Passive execution settings shared by planning and worker installation.
//! Each process supplies its own deadline and runtime capabilities.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct QueryOptions {
    pub query_max_run_time_ms: Option<u64>,
    pub enable_profile: bool,
    pub runtime_profile_report_interval: Option<i64>,
    /// Explicit session requests. Omission leaves the worker's own settings in force.
    pub task_concurrency: Option<i32>,
    pub max_drivers_per_task: Option<i32>,
    /// FE deployment input for planning and position-shard routing only.
    pub coordinator_task_concurrency: Option<i32>,
    pub query_memory_limit_per_node_bytes: Option<i64>,
    pub orc_use_column_names: bool,
    pub enable_file_metacache: bool,
    pub enable_file_pagecache: bool,
    pub runtime_filter_scan_wait_time_ms: Option<i64>,
    pub runtime_filter_wait_timeout_ms: Option<i32>,

    pub enable_join_runtime_bitset_filter: Option<bool>,
    pub global_runtime_filter_build_max_size: Option<i64>,
    pub cache: QueryCacheOptions,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct QueryCacheOptions {
    pub enable_scan_datacache: bool,
    pub enable_populate_datacache: bool,
    pub enable_datacache_async_populate_mode: bool,
    pub enable_datacache_io_adaptor: bool,
    pub enable_cache_select: bool,
    pub datacache_evict_probability: Option<i32>,
    pub datacache_priority: Option<i32>,
    pub datacache_ttl_seconds: Option<i64>,
    pub datacache_sharing_work_period: Option<i64>,
}
