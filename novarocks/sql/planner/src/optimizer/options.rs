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

//! Per-optimize-call configuration shared by logical rewrite and CBO drivers.

use std::collections::HashSet;
use std::num::NonZeroU32;
use std::time::Duration;

use crate::optimizer::cost::CostOptions;

/// User preference for the distribution of eligible joins.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum JoinDistributionType {
    #[default]
    Automatic,
    Broadcast,
    Partitioned,
}

impl JoinDistributionType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Automatic => "AUTOMATIC",
            Self::Broadcast => "BROADCAST",
            Self::Partitioned => "PARTITIONED",
        }
    }
}

impl std::str::FromStr for JoinDistributionType {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_uppercase().as_str() {
            "AUTOMATIC" => Ok(Self::Automatic),
            "BROADCAST" => Ok(Self::Broadcast),
            "PARTITIONED" => Ok(Self::Partitioned),
            _ => Err("Expected BROADCAST, PARTITIONED, or AUTOMATIC"),
        }
    }
}

/// User preference for changing the written order of joins.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum JoinReorderingStrategy {
    None,
    EliminateCrossJoins,
    #[default]
    Automatic,
}

impl JoinReorderingStrategy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::EliminateCrossJoins => "ELIMINATE_CROSS_JOINS",
            Self::Automatic => "AUTOMATIC",
        }
    }
}

impl std::str::FromStr for JoinReorderingStrategy {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_uppercase().as_str() {
            "NONE" => Ok(Self::None),
            "ELIMINATE_CROSS_JOINS" => Ok(Self::EliminateCrossJoins),
            "AUTOMATIC" => Ok(Self::Automatic),
            _ => Err("Expected NONE, ELIMINATE_CROSS_JOINS, or AUTOMATIC"),
        }
    }
}

/// The number of workers a statement is costed for, as observed by its caller.
///
/// Every optimization states it explicitly. `UNKNOWN` leaves costing on the
/// profile default, for callers that have no observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OptimizerWorkerCount(Option<NonZeroU32>);

impl OptimizerWorkerCount {
    pub const UNKNOWN: Self = Self(None);

    pub const fn new(workers: Option<NonZeroU32>) -> Self {
        Self(workers)
    }

    pub const fn get(self) -> Option<NonZeroU32> {
        self.0
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SessionOptimizerSettings {
    pub enable_ukfk_opt: bool,
    pub enable_query_rewrite_table_prune: bool,
    pub enable_cbo_table_prune: bool,
    pub enable_table_prune_on_update: bool,
    pub enable_eliminate_agg: bool,
    pub disabled_rules: Vec<String>,
    /// Trino's hidden switch. An absent override enables partial TopN.
    pub use_partial_topn: Option<bool>,
    /// Permit eligible aggregations to count empty partitions as present.
    pub optimize_metadata_queries: Option<bool>,
    /// Allow a bounded TopN for rankings with a window ORDER BY.
    pub optimize_top_n_ranking: Option<bool>,
    /// Trino's switch for ordering a complete relation on every producer. An
    /// absent value orders in parallel.
    pub distributed_sort: Option<bool>,
    /// Trino's switch for query ordering that no reader can observe. An absent
    /// value skips the redundant sort.
    pub skip_redundant_sort: Option<bool>,
    /// Session override for common-subexpression reuse (None = default true).
    pub enable_common_subexpr_reuse: Option<bool>,
    /// Session override for the RF build-side maximum size gate (bytes).
    /// `None` means use the StarRocks default (64 MiB).
    pub rf_build_max_bytes: Option<u64>,
    /// Session override for the RF build-side minimum size gate (bytes).
    /// `None` means use the StarRocks default (128 KiB).
    pub rf_build_min_bytes: Option<u64>,
    /// Session override for the RF probe-side minimum size gate (bytes).
    /// `None` means use the StarRocks default (100 KiB).
    pub rf_probe_min_bytes: Option<u64>,
    /// Session override for the RF probe-side minimum selectivity gate.
    /// `None` means use the StarRocks default (0.5).
    pub rf_probe_min_selectivity: Option<f64>,
    /// Session override for `enable_global_runtime_filter`.
    /// `None` means the default (enabled).
    pub enable_global_runtime_filter: Option<bool>,
    /// Session override for transparent MV query rewrite.
    /// `None` means the default (enabled).
    pub enable_materialized_view_rewrite: Option<bool>,
    /// Optional connector work only. Reading the requested columns remains mandatory.
    pub allow_pushdown_into_connectors: Option<bool>,
    /// Session override for connector static predicate pushdown.
    /// `None` means the default (enabled). This controls only whether Core
    /// offers static predicates to a connector; it never changes residual
    /// predicate evaluation.
    pub enable_connector_static_predicate_pushdown: Option<bool>,
    /// Whether an eligible filtering IN can use ordinary equality.
    /// This affects comparison semantics independently of optional rewrite rules.
    pub rewrite_filtering_semi_join_to_inner_join: Option<bool>,
    pub join_distribution_type: Option<JoinDistributionType>,
    /// `None` means the default (`AUTOMATIC`).
    pub join_reordering_strategy: Option<JoinReorderingStrategy>,
    /// Maximum number of joins reordered as one group. `None` means the default.
    pub max_reordered_joins: Option<usize>,
    /// Limit on the estimated size of one build copy for automatic broadcasts.
    pub join_max_broadcast_table_size_bytes: Option<u64>,
    /// Costing only. It takes precedence over the observed worker count.
    pub cost_estimation_worker_count: Option<i32>,
    /// Query memory budget frozen at admission. SQL applies this only to
    /// costing; it never consults the process-global runtime configuration.
    pub optimizer_query_mem_limit_bytes: Option<f64>,
    /// Session override for `enable_global_runtime_filter_cross_exchange`
    /// (None = built-in default, which is true). Setting false disables
    /// placing probe runtime filters across shuffle exchanges, for bisecting
    /// cross-fragment RF behavior.
    pub allow_cross_exchange_rf: Option<bool>,
}

impl SessionOptimizerSettings {
    pub const DEFAULT_OPTIMIZE_METADATA_QUERIES: bool = false;
    pub const DEFAULT_OPTIMIZE_TOP_N_RANKING: bool = true;
    pub const DEFAULT_REWRITE_FILTERING_SEMI_JOIN: bool = true;
    pub const DEFAULT_JOIN_MAX_BROADCAST_TABLE_SIZE_BYTES: u64 = 100 << 20;
    pub const DEFAULT_MAX_REORDERED_JOINS: usize = 8;
    /// Trino 484's domain. At most 63 inputs keep one join set in a `u64`.
    pub const MAX_REORDERED_JOINS_RANGE: std::ops::RangeInclusive<usize> = 2..=62;

    /// Declaration metadata from the original optimizer defaults. This is not
    /// a session initializer: resource overrides stay absent.
    pub fn declaration_defaults() -> Self {
        let original = OptimizerOptions::default_settings();
        let empty = Self::default();
        Self {
            use_partial_topn: Some(true),
            optimize_metadata_queries: Some(empty.metadata_queries_enabled()),
            optimize_top_n_ranking: Some(empty.top_n_ranking_enabled()),
            distributed_sort: Some(empty.sort_distributed()),
            skip_redundant_sort: Some(empty.redundant_sort_skipped()),
            enable_common_subexpr_reuse: Some(
                original.is_enabled(crate::optimizer::cse_pass::CSE_RULE),
            ),
            rf_build_max_bytes: Some(original.rf_build_max_bytes),
            rf_build_min_bytes: Some(original.rf_build_min_bytes),
            rf_probe_min_bytes: Some(original.rf_probe_min_bytes),
            rf_probe_min_selectivity: Some(original.rf_probe_min_selectivity),
            allow_cross_exchange_rf: Some(original.allow_cross_exchange_rf),
            rewrite_filtering_semi_join_to_inner_join: Some(
                empty.rewrite_filtering_semi_join_enabled(),
            ),
            join_distribution_type: Some(original.cost_options.join_distribution_type),
            join_reordering_strategy: Some(original.join_reordering_strategy),
            max_reordered_joins: Some(original.max_reordered_joins),
            join_max_broadcast_table_size_bytes: Some(
                original.cost_options.join_max_broadcast_table_size_bytes,
            ),
            enable_global_runtime_filter: Some(empty.global_runtime_filter_enabled()),
            enable_materialized_view_rewrite: Some(empty.mv_rewrite_enabled()),
            allow_pushdown_into_connectors: Some(empty.connector_pushdown_enabled()),
            enable_connector_static_predicate_pushdown: Some(
                empty.connector_static_predicate_pushdown_enabled(),
            ),
            ..empty
        }
    }

    pub fn set_disabled_rules(&mut self, rules: Vec<String>) {
        self.disabled_rules = rules;
    }

    pub fn set_enable_eliminate_agg(&mut self, enabled: bool) {
        self.enable_eliminate_agg = enabled;
    }

    pub fn set_enable_ukfk_opt(&mut self, enabled: bool) {
        self.enable_ukfk_opt = enabled;
    }

    pub(crate) fn metadata_queries_enabled(&self) -> bool {
        self.optimize_metadata_queries
            .unwrap_or(Self::DEFAULT_OPTIMIZE_METADATA_QUERIES)
    }

    pub(crate) fn top_n_ranking_enabled(&self) -> bool {
        self.optimize_top_n_ranking
            .unwrap_or(Self::DEFAULT_OPTIMIZE_TOP_N_RANKING)
    }

    pub(crate) fn sort_distributed(&self) -> bool {
        self.distributed_sort.unwrap_or(true)
    }

    pub(crate) fn redundant_sort_skipped(&self) -> bool {
        self.skip_redundant_sort.unwrap_or(true)
    }

    pub(crate) fn rewrite_filtering_semi_join_enabled(&self) -> bool {
        self.rewrite_filtering_semi_join_to_inner_join
            .unwrap_or(Self::DEFAULT_REWRITE_FILTERING_SEMI_JOIN)
    }

    pub(crate) fn global_runtime_filter_enabled(&self) -> bool {
        self.enable_global_runtime_filter.unwrap_or(true)
    }

    pub(crate) fn mv_rewrite_enabled(&self) -> bool {
        self.enable_materialized_view_rewrite.unwrap_or(true)
    }

    pub fn connector_pushdown_enabled(&self) -> bool {
        self.allow_pushdown_into_connectors.unwrap_or(true)
    }

    /// Return the frozen connector static-predicate admission policy.
    ///
    /// This controls only whether application scan preparation offers static
    /// predicates to a connector; SQL and Core always retain residual
    /// predicate evaluation.
    pub fn connector_static_predicate_pushdown_enabled(&self) -> bool {
        self.connector_pushdown_enabled()
            && self
                .enable_connector_static_predicate_pushdown
                .unwrap_or(true)
    }
}

/// Controls which rules fire and bounds resource use.
///
/// Constructed once per `optimize()` call. Held by both the logical rewrite
/// pipeline and the CBO search loop. Rule names live in a single namespace
/// shared across logical rewrite and CBO rules; names must be unique across
/// both rule families.
pub(crate) struct OptimizerOptions {
    pub(crate) topn_workers: Option<f64>,
    disabled_rules: HashSet<String>,
    /// Hard cap on each logical rewrite stage's tree-level fixed-point loop.
    pub rewrite_max_iterations: usize,
    /// Wall-clock budget for the entire `optimize()` call (existing constant; documented here).
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub optimize_timeout: Duration,
    /// Runtime-filter build-side maximum size gate (bytes).
    /// Shuffle joins with a build side larger than this are skipped.
    /// Default: 64 MiB (StarRocks SessionVariable.runtimeFilterMaxSize).
    pub rf_build_max_bytes: u64,
    /// Runtime-filter build-side minimum size gate (bytes).
    /// If the build side is at or below this threshold the selectivity check is
    /// skipped (always emit the RF). Default: 128 KiB.
    pub rf_build_min_bytes: u64,
    /// Runtime-filter probe-side minimum size gate (bytes).
    /// Non-local RFs whose probe side is below this threshold are rejected.
    /// Default: 100 KiB.
    pub rf_probe_min_bytes: u64,
    /// Runtime-filter minimum required selectivity for non-local RFs.
    /// The RF is emitted only when `build/probe <= 1 - min_selectivity`.
    /// Default: 0.5 (StarRocks RuntimeFilterDescription.MIN_RUNTIME_FILTER_SELECTIVITY).
    pub rf_probe_min_selectivity: f64,
    /// Hard cap on runtime-filter descriptors emitted by one optimize call.
    /// Prevents complex plans from producing unbounded RF lists.
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub rf_max_count: usize,
    /// Whether probe runtime filters may be placed across shuffle exchanges at
    /// all. When true, crossing is further gated per-join-distribution by
    /// `CrossExchangeMode` (see planner `runtime_filter_placement.rs`): Broadcast RFs cross
    /// unconditionally; Shuffle/Colocate RFs cross only exchanges that
    /// re-partition on the probe key (shuffle-key alignment). Probe pushdown
    /// always stops at outer/anti/null-preserving semantic boundaries
    /// regardless of this flag.
    pub allow_cross_exchange_rf: bool,
    /// How far the optimizer may change the written join order.
    pub join_reordering_strategy: JoinReorderingStrategy,
    /// Maximum number of joins reordered as one group.
    pub max_reordered_joins: usize,
    /// Physical operator cost-model options, including session resource-profile overrides.
    pub cost_options: CostOptions,
    /// Whether a complete order may be produced by every instance in parallel.
    pub distributed_sort: bool,
}

/// How one statement may produce a complete order or its first rows.
#[derive(Clone, Copy, Debug)]
pub(crate) struct OrderPolicy {
    /// A final TopN may select its candidates on every producer.
    pub(crate) split: bool,
    /// A limited sort may become a TopN.
    pub(crate) convert: bool,
    /// A complete order may sort on every producer and merge afterwards.
    pub(crate) distributed_sort: bool,
}

impl Default for OrderPolicy {
    fn default() -> Self {
        OptimizerOptions::default_settings().order_policy()
    }
}

impl OrderPolicy {
    pub(crate) fn can_convert(self, limit: Option<i64>, partition_limit: Option<usize>) -> bool {
        self.convert
            && super::cascades_rules::sort_limit_to_top_n::can_form_topn(limit, partition_limit)
    }
}

impl OptimizerOptions {
    pub(crate) fn order_policy(&self) -> OrderPolicy {
        OrderPolicy {
            split: self.is_enabled("SplitTopN"),
            convert: self.is_enabled("SortLimitToTopN") && self.is_enabled("TopNToPhysical"),
            distributed_sort: self.distributed_sort,
        }
    }

    pub(crate) fn default_settings() -> Self {
        Self {
            disabled_rules: HashSet::new(),
            rewrite_max_iterations: 32,
            optimize_timeout: Duration::from_secs(10),
            rf_build_max_bytes: 64 * 1024 * 1024,
            rf_build_min_bytes: 128 * 1024,
            rf_probe_min_bytes: 100 * 1024,
            rf_probe_min_selectivity: 0.5,
            rf_max_count: 1024,
            allow_cross_exchange_rf: true,
            join_reordering_strategy: JoinReorderingStrategy::default(),
            max_reordered_joins: SessionOptimizerSettings::DEFAULT_MAX_REORDERED_JOINS,
            cost_options: CostOptions::default(),
            topn_workers: None,
            distributed_sort: SessionOptimizerSettings::default().sort_distributed(),
        }
    }

    pub(crate) fn is_enabled(&self, rule_name: &str) -> bool {
        !self.disabled_rules.contains(rule_name)
    }

    pub(crate) fn disable(&mut self, rule_name: &str) {
        self.disabled_rules.insert(rule_name.to_string());
    }

    pub(crate) fn from_session(
        settings: &SessionOptimizerSettings,
        workers: OptimizerWorkerCount,
    ) -> Self {
        let mut opts = Self::default_settings();
        for rule_name in &settings.disabled_rules {
            opts.disable(rule_name);
        }
        if settings.use_partial_topn == Some(false) {
            for name in ["SplitTopN", "PushTopNThroughSetOp", "PushTopNThroughJoin"] {
                opts.disable(name);
            }
        }
        opts.distributed_sort = settings.sort_distributed();
        if settings.enable_common_subexpr_reuse == Some(false) {
            opts.disable(crate::optimizer::cse_pass::CSE_RULE);
        }
        if let Some(v) = settings.rf_build_max_bytes {
            opts.rf_build_max_bytes = v;
        }
        if let Some(v) = settings.rf_build_min_bytes {
            opts.rf_build_min_bytes = v;
        }
        if let Some(v) = settings.rf_probe_min_bytes {
            opts.rf_probe_min_bytes = v;
        }
        if let Some(v) = settings.rf_probe_min_selectivity {
            opts.rf_probe_min_selectivity = v;
        }
        if let Some(v) = settings.allow_cross_exchange_rf {
            opts.allow_cross_exchange_rf = v;
        }
        if let Some(strategy) = settings.join_reordering_strategy {
            opts.join_reordering_strategy = strategy;
        }
        if let Some(joins) = settings.max_reordered_joins {
            opts.max_reordered_joins = joins;
        }
        if let Some(mode) = settings.join_distribution_type {
            opts.cost_options.join_distribution_type = mode;
        }
        if let Some(bytes) = settings.join_max_broadcast_table_size_bytes {
            opts.cost_options.join_max_broadcast_table_size_bytes = bytes;
        }
        let mut profile = opts.cost_options.profile.clone();
        if let Some(query_mem_limit_bytes) = settings.optimizer_query_mem_limit_bytes {
            profile.query_mem_limit_bytes = query_mem_limit_bytes;
        }
        if let Some(v) = settings
            .cost_estimation_worker_count
            .map(f64::from)
            .or(workers.get().map(|count| f64::from(count.get())))
        {
            profile.effective_backend_count = v;
            opts.topn_workers = Some(v);
        }
        opts.cost_options.apply_profile(profile);
        opts
    }
}

#[cfg(test)]
mod tests;
