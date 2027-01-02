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
use super::super::{ClusterMemoryLimits, ExecutionPolicy};
use super::*;
use crate::statement_workers::WorkerWaitPolicy;
use novarocks_sql::compiler::{
    JoinDistributionType, JoinReorderingStrategy, SessionOptimizerSettings,
};
use std::num::NonZeroU32;

#[derive(Clone, Debug)]
pub struct SessionPropertyBaseline {
    pub(super) cluster_memory: ClusterMemoryLimits,
    pub(super) user_memory_visibility: SessionPropertyDefaultVisibility,
    pub(super) total_memory_visibility: SessionPropertyDefaultVisibility,
    pub(super) query_max_run_time: Duration,
    pub(super) query_max_run_time_display: String,
    pub(super) query_max_planning_time: PlanningTimeLimit,
    pub(super) query_max_planning_time_visibility: SessionPropertyDefaultVisibility,
    pub(super) worker_wait: WorkerWaitPolicy,
    pub(super) task_concurrency: Option<i32>,
    pub(super) task_concurrency_visibility: SessionPropertyDefaultVisibility,
    pub(super) required_workers_visibility: SessionPropertyDefaultVisibility,
    pub(super) required_workers_max_wait_visibility: SessionPropertyDefaultVisibility,
    pub(super) hide_inaccessible_columns: bool,
    pub(super) hide_inaccessible_columns_visibility: SessionPropertyDefaultVisibility,
    pub(super) max_recursion_depth: i32,
    pub(super) enable_dynamic_filtering: bool,
    pub(super) execution_policy: Arc<str>,
    pub(super) execution_policy_visibility: SessionPropertyDefaultVisibility,
    pub(super) distributed_sort: bool,
    pub(super) distributed_sort_visibility: SessionPropertyDefaultVisibility,
    pub(super) skip_redundant_sort: bool,
    pub(super) skip_redundant_sort_visibility: SessionPropertyDefaultVisibility,
    pub(super) optimize_metadata_queries: bool,
    pub(super) optimize_top_n_ranking: bool,
    pub(super) optimize_metadata_queries_visibility: SessionPropertyDefaultVisibility,
    pub(super) optimize_top_n_ranking_visibility: SessionPropertyDefaultVisibility,
    pub(super) rewrite_filtering_semi_join: bool,
    pub(super) rewrite_filtering_semi_join_visibility: SessionPropertyDefaultVisibility,
    pub(super) join_distribution_type: JoinDistributionType,
    pub(super) join_distribution_type_visibility: SessionPropertyDefaultVisibility,
    pub(super) join_reordering_strategy: JoinReorderingStrategy,
    pub(super) join_reordering_strategy_visibility: SessionPropertyDefaultVisibility,
    pub(super) max_reordered_joins: usize,
    pub(super) max_reordered_joins_visibility: SessionPropertyDefaultVisibility,
    pub(super) join_max_broadcast_table_size_bytes: u64,
    pub(super) join_max_broadcast_table_size_display: String,
    pub(super) join_max_broadcast_table_size_visibility: SessionPropertyDefaultVisibility,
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
            query_max_planning_time: PlanningTimeLimit::new(Duration::from_secs(600), "10.00m"),
            query_max_planning_time_visibility: SessionPropertyDefaultVisibility::Public,
            worker_wait: WorkerWaitPolicy::default(),
            task_concurrency: None,
            task_concurrency_visibility: SessionPropertyDefaultVisibility::Public,
            required_workers_visibility: SessionPropertyDefaultVisibility::Public,
            required_workers_max_wait_visibility: SessionPropertyDefaultVisibility::Public,
            hide_inaccessible_columns: false,
            hide_inaccessible_columns_visibility: SessionPropertyDefaultVisibility::Public,
            max_recursion_depth,
            enable_dynamic_filtering,
            execution_policy: ExecutionPolicy::DEFAULT_NAME.into(),
            execution_policy_visibility: SessionPropertyDefaultVisibility::Public,
            distributed_sort: true,
            distributed_sort_visibility: SessionPropertyDefaultVisibility::Public,
            skip_redundant_sort: true,
            skip_redundant_sort_visibility: SessionPropertyDefaultVisibility::Public,
            optimize_metadata_queries: SessionOptimizerSettings::DEFAULT_OPTIMIZE_METADATA_QUERIES,
            optimize_top_n_ranking: SessionOptimizerSettings::DEFAULT_OPTIMIZE_TOP_N_RANKING,
            optimize_metadata_queries_visibility: SessionPropertyDefaultVisibility::Public,
            optimize_top_n_ranking_visibility: SessionPropertyDefaultVisibility::Public,
            rewrite_filtering_semi_join:
                SessionOptimizerSettings::DEFAULT_REWRITE_FILTERING_SEMI_JOIN,
            rewrite_filtering_semi_join_visibility: SessionPropertyDefaultVisibility::Public,
            join_distribution_type: JoinDistributionType::default(),
            join_distribution_type_visibility: SessionPropertyDefaultVisibility::Public,
            join_reordering_strategy: JoinReorderingStrategy::default(),
            join_reordering_strategy_visibility: SessionPropertyDefaultVisibility::Public,
            max_reordered_joins: SessionOptimizerSettings::DEFAULT_MAX_REORDERED_JOINS,
            max_reordered_joins_visibility: SessionPropertyDefaultVisibility::Public,
            join_max_broadcast_table_size_bytes:
                SessionOptimizerSettings::DEFAULT_JOIN_MAX_BROADCAST_TABLE_SIZE_BYTES,
            join_max_broadcast_table_size_display: "100MB".into(),
            join_max_broadcast_table_size_visibility: SessionPropertyDefaultVisibility::Public,
            query_max_run_time_visibility: SessionPropertyDefaultVisibility::Public,
            max_recursion_depth_visibility: SessionPropertyDefaultVisibility::Public,
            enable_dynamic_filtering_visibility: SessionPropertyDefaultVisibility::Public,
        })
    }

    pub fn with_hide_inaccessible_columns(
        mut self,
        value: bool,
        visibility: SessionPropertyDefaultVisibility,
    ) -> Self {
        self.hide_inaccessible_columns = value;
        self.hide_inaccessible_columns_visibility = visibility;
        self
    }

    pub fn with_execution_policy(
        mut self,
        name: &str,
        visibility: SessionPropertyDefaultVisibility,
    ) -> Self {
        self.execution_policy = name.into();
        self.execution_policy_visibility = visibility;
        self
    }

    pub fn with_task_concurrency(
        mut self,
        concurrency: i32,
        visibility: SessionPropertyDefaultVisibility,
    ) -> Self {
        self.task_concurrency = Some(concurrency);
        self.task_concurrency_visibility = visibility;
        self
    }

    pub fn with_query_max_planning_time(
        mut self,
        limit: DurationValue,
        visibility: SessionPropertyDefaultVisibility,
    ) -> Result<Self, novarocks_config_value::ValueParseFailure> {
        self.query_max_planning_time = PlanningTimeLimit::new(
            Duration::from_millis(limit.round_millis()?),
            limit.canonical_text(),
        );
        self.query_max_planning_time_visibility = visibility;
        Ok(self)
    }

    pub fn with_required_workers(
        mut self,
        required: NonZeroU32,
        visibility: SessionPropertyDefaultVisibility,
    ) -> Self {
        self.worker_wait = self.worker_wait.with_required(required);
        self.required_workers_visibility = visibility;
        self
    }

    pub fn with_required_workers_max_wait(
        mut self,
        max_wait: DurationValue,
        visibility: SessionPropertyDefaultVisibility,
    ) -> Result<Self, novarocks_config_value::ValueParseFailure> {
        self.worker_wait = self.worker_wait.with_max_wait(max_wait)?;
        self.required_workers_max_wait_visibility = visibility;
        Ok(self)
    }

    pub fn with_distributed_sort(
        mut self,
        enabled: bool,
        visibility: SessionPropertyDefaultVisibility,
    ) -> Self {
        self.distributed_sort = enabled;
        self.distributed_sort_visibility = visibility;
        self
    }

    pub fn with_skip_redundant_sort(
        mut self,
        enabled: bool,
        visibility: SessionPropertyDefaultVisibility,
    ) -> Self {
        self.skip_redundant_sort = enabled;
        self.skip_redundant_sort_visibility = visibility;
        self
    }

    pub fn with_optimize_metadata_queries(
        mut self,
        enabled: bool,
        visibility: SessionPropertyDefaultVisibility,
    ) -> Self {
        self.optimize_metadata_queries = enabled;
        self.optimize_metadata_queries_visibility = visibility;
        self
    }

    pub fn with_optimize_top_n_ranking(
        mut self,
        enabled: bool,
        visibility: SessionPropertyDefaultVisibility,
    ) -> Self {
        self.optimize_top_n_ranking = enabled;
        self.optimize_top_n_ranking_visibility = visibility;
        self
    }

    pub fn with_rewrite_filtering_semi_join(
        mut self,
        enabled: bool,
        visibility: SessionPropertyDefaultVisibility,
    ) -> Self {
        self.rewrite_filtering_semi_join = enabled;
        self.rewrite_filtering_semi_join_visibility = visibility;
        self
    }

    pub fn with_join_distribution_type(
        mut self,
        mode: JoinDistributionType,
        visibility: SessionPropertyDefaultVisibility,
    ) -> Self {
        self.join_distribution_type = mode;
        self.join_distribution_type_visibility = visibility;
        self
    }

    pub fn with_join_reordering_strategy(
        mut self,
        strategy: JoinReorderingStrategy,
        visibility: SessionPropertyDefaultVisibility,
    ) -> Self {
        self.join_reordering_strategy = strategy;
        self.join_reordering_strategy_visibility = visibility;
        self
    }

    pub fn with_max_reordered_joins(
        mut self,
        joins: usize,
        visibility: SessionPropertyDefaultVisibility,
    ) -> Result<Self, SessionPropertyError> {
        if !SessionOptimizerSettings::MAX_REORDERED_JOINS_RANGE.contains(&joins) {
            return Err(SessionPropertyError::InvalidDeclaration {
                detail: "optimizer.max-reordered-joins must be from 2 to 62",
            });
        }
        self.max_reordered_joins = joins;
        self.max_reordered_joins_visibility = visibility;
        Ok(self)
    }

    pub fn with_join_max_broadcast_table_size(
        mut self,
        size: &str,
        visibility: SessionPropertyDefaultVisibility,
    ) -> Result<Self, novarocks_config_value::DataSizeParseFailure> {
        self.join_max_broadcast_table_size_bytes = parse_data_size(size)?;
        self.join_max_broadcast_table_size_display = size.to_owned();
        self.join_max_broadcast_table_size_visibility = visibility;
        Ok(self)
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
        state.execution_settings.coordinator_task_concurrency = self.task_concurrency;
        state.execution_settings.execution_policy = Some(Arc::clone(&self.execution_policy));
        state.execution_settings.cluster_memory = self.cluster_memory;
        state
            .execution_settings
            .set_query_max_run_time(self.query_max_run_time);
        state
            .execution_settings
            .set_query_max_planning_time(self.query_max_planning_time.clone());
        state.execution_settings.worker_wait = self.worker_wait.clone();
        state.optimizer_settings.enable_global_runtime_filter = Some(self.enable_dynamic_filtering);
        state.optimizer_settings.allow_pushdown_into_connectors = Some(true);
        state.optimizer_settings.distributed_sort = Some(self.distributed_sort);
        state.optimizer_settings.skip_redundant_sort = Some(self.skip_redundant_sort);
        state.optimizer_settings.optimize_metadata_queries = Some(self.optimize_metadata_queries);
        state.optimizer_settings.optimize_top_n_ranking = Some(self.optimize_top_n_ranking);
        state
            .optimizer_settings
            .rewrite_filtering_semi_join_to_inner_join = Some(self.rewrite_filtering_semi_join);
        state.optimizer_settings.join_distribution_type = Some(self.join_distribution_type);
        state.optimizer_settings.join_reordering_strategy = Some(self.join_reordering_strategy);
        state.optimizer_settings.max_reordered_joins = Some(self.max_reordered_joins);
        state.optimizer_settings.join_max_broadcast_table_size_bytes =
            Some(self.join_max_broadcast_table_size_bytes);
        state.sql_semantics = state
            .sql_semantics
            .clone()
            .with_recursive_cte_max_depth(self.max_recursion_depth)
            .with_hide_inaccessible_columns(self.hide_inaccessible_columns);
    }
}
