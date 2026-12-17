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

//! The FE's typed deployment input for new sessions and RESET.
use super::super::ClusterMemoryLimits;
use super::*;

#[derive(Clone, Debug)]
pub struct SessionPropertyBaseline {
    pub(super) cluster_memory: ClusterMemoryLimits,
    pub(super) user_memory_visibility: SessionPropertyDefaultVisibility,
    pub(super) total_memory_visibility: SessionPropertyDefaultVisibility,
    pub(super) query_max_run_time: Duration,
    pub(super) query_max_run_time_display: String,
    pub(super) max_recursion_depth: i32,
    pub(super) enable_dynamic_filtering: bool,
    pub(super) query_max_run_time_visibility: SessionPropertyDefaultVisibility,
    pub(super) max_recursion_depth_visibility: SessionPropertyDefaultVisibility,
    pub(super) enable_dynamic_filtering_visibility: SessionPropertyDefaultVisibility,
}

impl SessionPropertyBaseline {
    pub fn trino_defaults() -> Result<Self, SessionPropertyError> {
        let run_time =
            parse_duration("100d").map_err(|_| SessionPropertyError::InvalidDeclaration {
                detail: "Invalid built-in default for query.max-run-time",
            })?;
        Self::new(
            run_time,
            novarocks_sql::sql_mode::DEFAULT_RECURSIVE_CTE_MAX_DEPTH,
            true,
        )
    }

    pub fn new(
        query_max_run_time: DurationValue,
        max_recursion_depth: i32,
        enable_dynamic_filtering: bool,
    ) -> Result<Self, SessionPropertyError> {
        let millis = query_max_run_time.round_millis().map_err(|_| {
            SessionPropertyError::InvalidDeclaration {
                detail: "query.max-run-time must be representable in milliseconds",
            }
        })?;
        if max_recursion_depth < 1 {
            return Err(SessionPropertyError::InvalidDeclaration {
                detail: "max-recursion-depth must be at least one",
            });
        }
        Ok(Self {
            cluster_memory: ClusterMemoryLimits::default(),
            user_memory_visibility: SessionPropertyDefaultVisibility::Public,
            total_memory_visibility: SessionPropertyDefaultVisibility::Public,
            query_max_run_time: Duration::from_millis(millis),
            query_max_run_time_display: query_max_run_time.canonical_text(),
            max_recursion_depth,
            enable_dynamic_filtering,
            query_max_run_time_visibility: SessionPropertyDefaultVisibility::Public,
            max_recursion_depth_visibility: SessionPropertyDefaultVisibility::Public,
            enable_dynamic_filtering_visibility: SessionPropertyDefaultVisibility::Public,
        })
    }

    pub fn with_cluster_memory(
        mut self,
        limits: ClusterMemoryLimits,
        user_visibility: SessionPropertyDefaultVisibility,
        total_visibility: SessionPropertyDefaultVisibility,
    ) -> Self {
        self.cluster_memory = limits;
        self.user_memory_visibility = user_visibility;
        self.total_memory_visibility = total_visibility;
        self
    }

    pub fn with_default_visibility(
        mut self,
        query_max_run_time: SessionPropertyDefaultVisibility,
        max_recursion_depth: SessionPropertyDefaultVisibility,
        enable_dynamic_filtering: SessionPropertyDefaultVisibility,
    ) -> Self {
        self.query_max_run_time_visibility = query_max_run_time;
        self.max_recursion_depth_visibility = max_recursion_depth;
        self.enable_dynamic_filtering_visibility = enable_dynamic_filtering;
        self
    }

    pub(in crate::sql::session) fn project_into(&self, state: &mut SessionSqlState) {
        state.execution_settings.cluster_memory = self.cluster_memory;
        state
            .execution_settings
            .set_query_max_run_time(self.query_max_run_time);
        state.optimizer_settings.enable_global_runtime_filter = Some(self.enable_dynamic_filtering);
        state.sql_semantics = state
            .sql_semantics
            .clone()
            .with_recursive_cte_max_depth(self.max_recursion_depth);
    }
}
