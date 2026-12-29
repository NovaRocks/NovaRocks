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

use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::ConnectorError;
use novarocks_resource_api::stop::StopToken;
use std::time::{Duration, Instant};

/// One process-local deadline shared by all tasks of the NodeExecution.
pub use novarocks_connector_api::connector::ConnectorDeadline as InstalledQueryDeadline;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct QueryOptions {
    pub query_max_run_time_ms: Option<u64>,
    pub query_deadline: Option<InstalledQueryDeadline>,
    pub enable_profile: bool,
    pub runtime_profile_report_interval: Option<i64>,
    pub task_concurrency: Option<i32>,
    pub max_drivers_per_task: Option<i32>,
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

use novarocks_execution_types::query_options::{
    QueryCacheOptions, QueryOptions as QueryOptionsParts,
};
impl QueryOptions {
    pub fn from_parts(parts: QueryOptionsParts) -> Self {
        Self {
            query_max_run_time_ms: parts.query_max_run_time_ms,
            query_deadline: None,
            enable_profile: parts.enable_profile,
            runtime_profile_report_interval: parts.runtime_profile_report_interval,
            task_concurrency: parts.task_concurrency,
            max_drivers_per_task: parts.max_drivers_per_task,
            query_memory_limit_per_node_bytes: parts.query_memory_limit_per_node_bytes,
            orc_use_column_names: parts.orc_use_column_names,
            enable_file_metacache: parts.enable_file_metacache,
            enable_file_pagecache: parts.enable_file_pagecache,
            runtime_filter_scan_wait_time_ms: parts.runtime_filter_scan_wait_time_ms,
            runtime_filter_wait_timeout_ms: parts.runtime_filter_wait_timeout_ms,

            enable_join_runtime_bitset_filter: parts.enable_join_runtime_bitset_filter,
            global_runtime_filter_build_max_size: parts.global_runtime_filter_build_max_size,
            cache: parts.cache,
        }
    }

    pub const fn task_concurrency(&self) -> Option<i32> {
        self.task_concurrency
    }

    pub const fn query_max_run_time_ms(&self) -> Option<u64> {
        self.query_max_run_time_ms
    }

    pub(crate) fn elapsed_query_failure(&self) -> Option<crate::runtime::task::ExecutionFailure> {
        let deadline = self.query_deadline.as_ref()?.current();
        (Instant::now() >= deadline).then(|| {
            use novarocks_failure_types::BoundedDetail;
            let detail = match self.query_max_run_time_ms {
                Some(timeout_ms) => BoundedDetail::truncating_display(format_args!(
                    "query timed out after {timeout_ms} ms"
                )),
                None => BoundedDetail::truncating("query deadline elapsed"),
            };
            crate::exec::pipeline::driver_failure::DriverFailure::DeadlineExceeded(detail).into()
        })
    }

    pub fn connector_request_context(
        &self,
        stop: StopToken,
        identity: novarocks_connector_types::OperationIdentity,
    ) -> Result<ConnectorRequestContext, ConnectorError> {
        match &self.query_deadline {
            Some(deadline) => {
                ConnectorRequestContext::try_new_with_query_deadline(deadline, stop, identity)
            }
            None if self.query_max_run_time_ms.is_none() => ConnectorRequestContext::try_new(
                Instant::now() + Duration::from_secs(300),
                stop,
                identity,
            ),
            None => Err(ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                "configured query run time has no installed deadline",
            )),
        }
    }

    pub const fn orc_use_column_names(&self) -> bool {
        self.orc_use_column_names
    }

    pub const fn enable_file_metacache(&self) -> bool {
        self.enable_file_metacache
    }

    pub const fn enable_file_pagecache(&self) -> bool {
        self.enable_file_pagecache
    }

    pub const fn runtime_filter_scan_wait_time_ms(&self) -> Option<i64> {
        self.runtime_filter_scan_wait_time_ms
    }

    pub const fn runtime_filter_wait_timeout_ms(&self) -> Option<i32> {
        self.runtime_filter_wait_timeout_ms
    }

    pub const fn enable_join_runtime_bitset_filter(&self) -> Option<bool> {
        self.enable_join_runtime_bitset_filter
    }

    pub const fn cache(&self) -> &QueryCacheOptions {
        &self.cache
    }

    pub const fn enable_profile(&self) -> bool {
        self.enable_profile
    }

    pub const fn runtime_profile_report_interval(&self) -> Option<i64> {
        self.runtime_profile_report_interval
    }
}
