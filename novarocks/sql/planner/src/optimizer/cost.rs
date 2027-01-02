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

//! Cost model for physical operators in the Cascades optimizer.
//!
//! Search and extraction use per-operator CPU, memory and network estimates.
//! Joins charge build copies. Exchanges, including ordered TopN edges, charge for transfers.

use super::memo::TotalCost;
use super::operator::HashJoinBuildSide;
use super::operator::{
    AggMode, JoinDistribution, Operator, PhysicalHashAggregateOp, PhysicalHashJoinOp, ScanOp,
};
use super::options::{JoinDistributionType, SessionOptimizerSettings};
use super::property::DistributionSpec;
use super::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::derive::PropertyAlternativeKind;
use crate::optimizer::statistics::{
    CostEstimate, DEFAULT_CPU_COST_WEIGHT, DEFAULT_MEMORY_COST_WEIGHT, DEFAULT_NETWORK_COST_WEIGHT,
    KnownCosts, MAX_FINITE_COST, Statistics, TableStatistics, finite_non_negative_dimension,
};
use crate::optimizer::stats::selection;
use crate::optimizer::stats_input::OptimizerStatsInput;

/// Fixed startup cost for distribution/exchange operators and enforcers.
/// Exchange setup and sender synchronization are visible for tiny joins,
/// especially in debug builds, so a pure byte cost makes small shuffles look
/// unrealistically cheap. Explicit exchanges and enforcers use the same kernel.
pub(crate) const DISTRIBUTION_STARTUP_COST: f64 = 16.0 * 1024.0 * 1024.0;

/// Penalty multiplier for non-equi hash joins (has `other_condition`).
/// Matches StarRocks optimizer's execute-cost penalty coefficient.
const NON_EQUI_JOIN_COST_PENALTY: f64 = 2.0;

/// Penalty multiplier for nest-loop join execution cost.
/// NLJ is O(N*M) and should be heavily penalized relative to hash join.
const NEST_LOOP_COST_PENALTY: f64 = 100.0;

const DEFAULT_ROW_WIDTH: f64 = 8.0;

pub(crate) struct CostInput<'a> {
    pub op: &'a Operator,
    pub own_stats: &'a Statistics,
    pub child_stats: &'a [&'a Statistics],
    pub alt_kind: &'a PropertyAlternativeKind,
    pub scalars: Option<&'a ScalarArena>,
    pub stats_input: Option<&'a OptimizerStatsInput>,
    pub options: &'a CostOptions,
}

/// Estimate the self-cost of a single operator.
///
/// `own_stats`   — output statistics of the operator itself.
/// `child_stats` — output statistics of each child, in order
///                  (physical left, right order irrespective of build side).
///
/// Returns `0.0` for logical operators (they should never be costed).
pub(crate) fn compute_cost(
    op: &Operator,
    own_stats: &Statistics,
    child_stats: &[&Statistics],
) -> TotalCost {
    match op {
        // ------------------------------------------------------------------
        // Logical operators — not costed
        // ------------------------------------------------------------------
        Operator::LogicalScan(_)
        | Operator::LogicalFilter(_)
        | Operator::LogicalProject(_)
        | Operator::LogicalAggregate(_)
        | Operator::LogicalJoin(_)
        | Operator::LogicalSort(_)
        | Operator::LogicalLimit(_)
        | Operator::LogicalTopN(_)
        | Operator::LogicalWindow(_)
        | Operator::LogicalRowPattern(_)
        | Operator::LogicalUnion(_)
        | Operator::LogicalIntersect(_)
        | Operator::LogicalExcept(_)
        | Operator::LogicalValues(_)
        | Operator::LogicalSystemTable(_)
        | Operator::LogicalGenerateSeries(_)
        | Operator::LogicalTableFunction(_)
        | Operator::LogicalRepeat(_)
        | Operator::LogicalChangeEventExpand(_)
        | Operator::LogicalCTEAnchor(_)
        | Operator::LogicalCTEProduce(_)
        | Operator::LogicalCTEConsume(_)
        | Operator::LogicalAssertOneRow(_)
        // IMV markers are eliminated before costing; unreachable here.
        | Operator::LogicalImvDelta(_)
        | Operator::LogicalImvVersion(_) => 0.0,

        // ------------------------------------------------------------------
        // Physical operators
        // ------------------------------------------------------------------
        Operator::PhysicalScan(scan) => scan_cost_size(scan, own_stats),

        Operator::PhysicalFilter(_) => own_stats.output_row_count * own_stats.avg_row_size() * 0.01,

        Operator::PhysicalProject(_) => own_stats.output_row_count * 0.01,

        Operator::PhysicalHashJoin(_) | Operator::PhysicalDistribution(_) => {
            // Scalar callers use the same dimensional kernels as search.
            let options = CostOptions::default();
            compute_cost_estimate(&CostInput {
                op,
                own_stats,
                child_stats,
                alt_kind: &PropertyAlternativeKind::Default,
                scalars: None,
                stats_input: None,
                options: &options,
            })
            .total_with_options(&options)
        }
        Operator::PhysicalNestLoopJoin(_) => {
            let left_rows = child_stats
                .first()
                .map(|s| s.output_row_count)
                .unwrap_or(0.0);
            let right_rows = child_stats
                .get(1)
                .map(|s| s.output_row_count)
                .unwrap_or(0.0);
            let avg_row_size = own_stats.avg_row_size();
            left_rows * right_rows * avg_row_size * NEST_LOOP_COST_PENALTY
        }

        Operator::PhysicalHashAggregate(a) => {
            let input_size = child_stats.first().map(|s| s.compute_size()).unwrap_or(0.0);
            match a.mode {
                AggMode::Single => input_size,
                AggMode::Local => input_size * 0.5,
                AggMode::Global => input_size * 0.3,
                // DISTINCT multi-phase agg phases use the same reduction factor
                // as Global. This is a rough approximation — DistinctGlobal
                // typically processes more rows than Global (it groups by g+x,
                // not just g), so this may underestimate its cost.
                AggMode::DistinctGlobal | AggMode::DistinctLocal => input_size * 0.3,
            }
        }

        Operator::PhysicalSort(_) => {
            let n = own_stats.output_row_count.max(1.0);
            n * n.log2()
        }

        Operator::PhysicalTopN(t) => {
            // Physical model: TopN scans all input rows (size = child's output row count)
            // and maintains a heap of size k = min(input_rows, limit + offset).
            // Total cost: input_rows * log2(k).
            let input_rows = child_stats
                .first()
                .map(|s| s.output_row_count)
                .unwrap_or(own_stats.output_row_count)
                .max(1.0);
            let k = match (t.limit, t.offset) {
                (Some(l), Some(o)) => ((l as f64) + (o as f64)).min(input_rows).max(1.0),
                (Some(l), None) => (l as f64).min(input_rows).max(1.0),
                _ => input_rows,
            };
            // Guard against log2(1)=0 when limit=1: lower-bound the per-row work at 1.0.
            input_rows * k.log2().max(1.0)
        }

        Operator::PhysicalLimit(_) => 0.01,

        Operator::PhysicalAssertOneRow(_) => 0.01,

        Operator::PhysicalCTEAnchor(_) => 0.0,

        // Window, Repeat, Union, Intersect, Except, Values, GenerateSeries,
        // and CTE operators use a lightweight default.
        Operator::PhysicalWindow(_)
        | Operator::PhysicalRowPattern(_)
        | Operator::PhysicalRepeat(_)
        | Operator::PhysicalChangeEventExpand(_)
        | Operator::LogicalContentApply(_)
        | Operator::PhysicalContentApply(_)
        | Operator::LogicalPersistentGroupingHash(_)
        | Operator::PhysicalPersistentGroupingHash(_)
        | Operator::PhysicalUnion(_)
        | Operator::PhysicalIntersect(_)
        | Operator::PhysicalExcept(_)
        | Operator::PhysicalValues(_)
        | Operator::PhysicalSystemTable(_)
        | Operator::PhysicalGenerateSeries(_)
        | Operator::PhysicalTableFunction(_)
        | Operator::PhysicalCTEProduce(_)
        | Operator::PhysicalCTEConsume(_) => own_stats.output_row_count * 0.01,
    }
}

/// Default per-query planning-time memory budget (StarRocks maxExecMemByte analog).
const DEFAULT_QUERY_MEM_LIMIT_BYTES: f64 = 2.0 * 1024.0 * 1024.0 * 1024.0;
/// CI distributed baseline backend count (1 FE + 3 BE). NOT a standalone assumption.
const DEFAULT_EFFECTIVE_BACKEND_COUNT: f64 = 3.0;

/// Admission supplies the live topology. Only the costing count may be overridden.
#[derive(Clone, Debug)]
pub(crate) struct ClusterResourceProfile {
    pub effective_backend_count: f64,
    pub query_mem_limit_bytes: f64,
}

impl Default for ClusterResourceProfile {
    fn default() -> Self {
        Self {
            effective_backend_count: DEFAULT_EFFECTIVE_BACKEND_COUNT,
            query_mem_limit_bytes: DEFAULT_QUERY_MEM_LIMIT_BYTES,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct CostOptions {
    pub cpu_weight: f64,
    pub memory_weight: f64,
    pub network_weight: f64,
    pub backend_factor: f64,
    pub join_distribution_type: JoinDistributionType,
    pub join_max_broadcast_table_size_bytes: u64,
    pub profile: ClusterResourceProfile,
    pub hash_table_per_row_overhead_bytes: f64,
    pub hash_table_load_factor: f64,

    pub predicate_cost_factor: f64,
    pub projection_cost_factor: f64,
    pub hash_cost_factor: f64,
    pub sort_cost_factor: f64,
    pub topn_cost_factor: f64,
    pub aggregate_cost_factor: f64,
    pub exchange_startup_cost: f64,
}

impl Default for CostOptions {
    fn default() -> Self {
        Self {
            cpu_weight: DEFAULT_CPU_COST_WEIGHT,
            memory_weight: DEFAULT_MEMORY_COST_WEIGHT,
            network_weight: DEFAULT_NETWORK_COST_WEIGHT,
            backend_factor: DEFAULT_EFFECTIVE_BACKEND_COUNT,
            join_distribution_type: JoinDistributionType::Automatic,
            join_max_broadcast_table_size_bytes:
                SessionOptimizerSettings::DEFAULT_JOIN_MAX_BROADCAST_TABLE_SIZE_BYTES,
            profile: ClusterResourceProfile::default(),
            hash_table_per_row_overhead_bytes: 16.0,
            hash_table_load_factor: 0.75,

            predicate_cost_factor: 0.02,
            projection_cost_factor: 0.01,
            hash_cost_factor: 1.0,
            sort_cost_factor: 1.0,
            topn_cost_factor: 1.0,
            aggregate_cost_factor: 1.0,
            exchange_startup_cost: DISTRIBUTION_STARTUP_COST,
        }
    }
}

impl CostOptions {
    /// Install a profile and refresh the cached `backend_factor` projection.
    /// `backend_factor` is always the normalized effective backend count, so
    /// existing `options.backend_factor` call sites need no change.
    pub(crate) fn apply_profile(&mut self, mut profile: ClusterResourceProfile) {
        let backends = normalized_effective_backend_count(profile.effective_backend_count);
        profile.effective_backend_count = backends;
        profile.query_mem_limit_bytes =
            normalized_positive_bytes(profile.query_mem_limit_bytes, DEFAULT_QUERY_MEM_LIMIT_BYTES);
        self.backend_factor = backends;
        self.profile = profile;
    }
}

fn normalized_positive_bytes(value: f64, default_value: f64) -> f64 {
    if value.is_finite() && value > 0.0 {
        finite_non_negative_cost(value)
    } else {
        default_value
    }
}

fn normalized_effective_backend_count(value: f64) -> f64 {
    if value.is_finite() && value > 0.0 {
        value.max(1.0)
    } else {
        1.0
    }
}

fn finite_non_negative_cost(value: f64) -> f64 {
    finite_non_negative_dimension(value)
}

fn cost_row_count(stats: &Statistics) -> f64 {
    let rows = stats.output_row_count;
    if rows.is_finite() {
        if rows > 0.0 {
            finite_non_negative_cost(rows)
        } else {
            1.0
        }
    } else if rows.is_infinite() && rows.is_sign_positive() {
        MAX_FINITE_COST
    } else {
        1.0
    }
}

fn cost_row_width(stats: &Statistics) -> f64 {
    stats.avg_row_size()
}

fn safe_compute_size(stats: &Statistics) -> f64 {
    finite_non_negative_cost(cost_row_count(stats) * cost_row_width(stats))
}

/// Payload at the configured load factor plus the per-row indexing overhead
/// of one hash table. The exchange transfers only the payload.
pub(crate) fn estimated_build_hash_table_bytes(
    build_stats: &Statistics,
    options: &CostOptions,
) -> f64 {
    let payload = safe_compute_size(build_stats);
    let rows = cost_row_count(build_stats);
    let load_factor = if options.hash_table_load_factor.is_nan() {
        0.75
    } else {
        options.hash_table_load_factor.clamp(0.5, 1.0)
    };
    let per_row = options.hash_table_per_row_overhead_bytes.max(0.0);
    finite_non_negative_cost(payload / load_factor + rows * per_row)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BroadcastBasis {
    Eligible,
    Forced,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct BroadcastDecision {
    pub policy: JoinDistributionType,
    pub basis: BroadcastBasis,
    pub build_side: HashJoinBuildSide,
    pub build_bytes: f64,
    pub grounded_bytes: Option<f64>,
    pub limit_bytes: u64,
    pub costing_workers: u32,
}

pub(crate) fn grounded_bytes(stats: &Statistics) -> Option<f64> {
    if !stats.bytes_known() {
        return None;
    }
    let bytes = stats.grounded_rows.value()? * stats.avg_row_size();
    (bytes.is_finite() && bytes < MAX_FINITE_COST).then_some(bytes)
}

impl BroadcastDecision {
    pub(crate) fn new(
        basis: BroadcastBasis,
        build_side: HashJoinBuildSide,
        build: &Statistics,
        options: &CostOptions,
    ) -> Self {
        Self {
            policy: options.join_distribution_type,
            basis,
            build_side,
            build_bytes: safe_compute_size(build),
            grounded_bytes: grounded_bytes(build),
            limit_bytes: options.join_max_broadcast_table_size_bytes,
            costing_workers: options.backend_factor as u32,
        }
    }
}

fn scan_cost_size(scan: &ScanOp, stats: &Statistics) -> f64 {
    let Some(required_columns) = scan.required_columns.as_ref() else {
        return safe_compute_size(stats);
    };
    finite_non_negative_cost(stats.compute_size_for_columns(required_columns))
}

fn scan_required_column_names(scan: &ScanOp) -> Vec<String> {
    let column_ids = scan.required_columns.as_deref();
    let mut out = Vec::new();
    for column in scan
        .columns
        .iter()
        .filter(|column| column_ids.is_none_or(|required| required.contains(&column.column_id)))
    {
        let lower = column.name.to_ascii_lowercase();
        if !out.iter().any(|existing| existing == &lower) {
            out.push(lower);
        }
    }
    out
}

fn table_scan_row_count(table_stats: &TableStatistics) -> f64 {
    let rows = table_stats.row_count as f64;
    if rows.is_finite() && rows > 0.0 {
        finite_non_negative_cost(rows)
    } else {
        1.0
    }
}

fn table_column_width(table_stats: &TableStatistics, column_name: &str) -> f64 {
    table_stats
        .column_stats
        .get(&column_name.to_ascii_lowercase())
        .map(|stat| stat.row_size())
        .filter(|width| width.is_finite() && *width > 0.0)
        .map(finite_non_negative_cost)
        .unwrap_or(DEFAULT_ROW_WIDTH)
}

fn scan_bound_table_statistics(
    scan: &ScanOp,
    stats_input: Option<&OptimizerStatsInput>,
) -> Option<TableStatistics> {
    let stats_ref = scan.stats_ref?;
    stats_input?
        .query_stats()
        .get(stats_ref)
        .and_then(|base| TableStatistics::try_from_base_stats_with_confidence(base, &scan.columns))
        .map(|(stats, _)| stats)
}

fn scan_file_bytes(scan: &ScanOp, input: &CostInput<'_>) -> Option<u128> {
    input.stats_input?.query_stats().file_bytes(scan.stats_ref?)
}

fn scan_input_cost_size(scan: &ScanOp, input: &CostInput<'_>) -> f64 {
    if let Some(bytes) = scan_file_bytes(scan, input) {
        return finite_non_negative_cost(bytes as f64);
    }
    if let Some((estimate, _)) = input
        .stats_input
        .and_then(|stats| selection::input(scan, stats))
        && estimate.rows.is_some()
    {
        return scan_cost_size(scan, &selection::base(scan, estimate));
    }
    let Some(table_stats) = scan_bound_table_statistics(scan, input.stats_input) else {
        return scan_cost_size(scan, input.own_stats);
    };
    let required_columns = scan_required_column_names(scan);
    if required_columns.is_empty() {
        return scan_cost_size(scan, input.own_stats);
    }
    let row_count = table_scan_row_count(&table_stats);
    let row_width = required_columns.iter().fold(0.0, |acc, column| {
        finite_non_negative_cost(acc + table_column_width(&table_stats, column))
    });
    finite_non_negative_cost(row_count * row_width)
}

fn scan_input_row_count(scan: &ScanOp, input: &CostInput<'_>) -> f64 {
    if let Some(rows) = input
        .stats_input
        .and_then(|stats| selection::input(scan, stats)?.0.rows)
    {
        return rows.get().max(1.);
    }
    scan_bound_table_statistics(scan, input.stats_input)
        .map(|stats| table_scan_row_count(&stats))
        .unwrap_or_else(|| cost_row_count(input.own_stats))
}

fn estimate_scan_cost_estimate(input: &CostInput<'_>, scan: &ScanOp) -> CostEstimate {
    let payload_cost = scan_input_cost_size(scan, input);
    let predicate_cost = if scan.predicates.is_empty() {
        0.0
    } else {
        finite_non_negative_cost(
            scan_input_row_count(scan, input)
                * scalar_list_complexity(input.scalars, &scan.predicates)
                * input.options.predicate_cost_factor,
        )
    };
    // Frozen file bytes ground the payload without a row count. Predicates are
    // always charged per row.
    let payload_known = scan_file_bytes(scan, input).is_some() || input.own_stats.rows_known();
    let predicates_known = scan.predicates.is_empty() || input.own_stats.rows_known();
    CostEstimate {
        cpu_cost: finite_non_negative_cost(payload_cost + predicate_cost),
        memory_cost: 0.0,
        network_cost: 0.0,
        known: KnownCosts {
            cpu: payload_known && predicates_known,
            ..KnownCosts::ALL
        },
    }
}

fn stats_has_positive_overflow_signal(stats: &Statistics) -> bool {
    safe_compute_size(stats) >= MAX_FINITE_COST
}

fn sanitize_legacy_fallback_cost(
    legacy_cost: TotalCost,
    own_stats: &Statistics,
    child_stats: &[&Statistics],
) -> TotalCost {
    if legacy_cost.is_nan()
        && (stats_has_positive_overflow_signal(own_stats)
            || child_stats
                .iter()
                .any(|stats| stats_has_positive_overflow_signal(stats)))
    {
        MAX_FINITE_COST
    } else {
        finite_non_negative_cost(legacy_cost)
    }
}

impl CostEstimate {
    pub(crate) fn total_with_options(&self, options: &CostOptions) -> TotalCost {
        self.weighted_total(
            options.cpu_weight,
            options.memory_weight,
            options.network_weight,
        )
    }
}

#[recursive::recursive]
fn scalar_complexity(arena: Option<&ScalarArena>, expr: ScalarId) -> f64 {
    let Some(arena) = arena else {
        return 1.0;
    };
    match arena.node(expr) {
        ScalarNode::ColumnRef(_)
        | ScalarNode::StaticMark
        | ScalarNode::LocalValue(_)
        | ScalarNode::LambdaParamRef { .. }
        | ScalarNode::Literal(_)
        | ScalarNode::Constant(_) => 0.1,
        ScalarNode::Nested(child) | ScalarNode::Cast { child, .. } => {
            0.2 + scalar_complexity(Some(arena), *child)
        }
        ScalarNode::IsNull { child, .. } => 0.5 + scalar_complexity(Some(arena), *child),
        ScalarNode::BooleanConnective { left, right, .. }
        | ScalarNode::Let {
            initializer: left,
            body: right,
            ..
        } => 1.0 + scalar_complexity(Some(arena), *left) + scalar_complexity(Some(arena), *right),
        ScalarNode::FunctionCall { args, .. } => {
            3.0 + args
                .iter()
                .map(|arg| scalar_complexity(Some(arena), *arg))
                .sum::<f64>()
        }
        ScalarNode::LambdaFunction { body, .. } | ScalarNode::Lambda { body, .. } => {
            2.0 + scalar_complexity(Some(arena), *body)
        }
        ScalarNode::AggregateCall { args, order_by, .. } => {
            2.0 + args
                .iter()
                .map(|arg| scalar_complexity(Some(arena), *arg))
                .sum::<f64>()
                + order_by.len() as f64
        }
        ScalarNode::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            operand
                .map(|expr| scalar_complexity(Some(arena), expr))
                .unwrap_or(0.0)
                + when_then
                    .iter()
                    .map(|(when, then)| {
                        scalar_complexity(Some(arena), *when)
                            + scalar_complexity(Some(arena), *then)
                    })
                    .sum::<f64>()
                + else_expr
                    .map(|expr| scalar_complexity(Some(arena), expr))
                    .unwrap_or(0.0)
                + 1.0
        }
        ScalarNode::WindowCall {
            args,
            partition_by,
            window_frame,
            order_by,
            ..
        } => {
            4.0 + args
                .iter()
                .chain(partition_by.iter())
                .chain(window_frame.iter().flat_map(|frame| frame.inputs()))
                .map(|arg| scalar_complexity(Some(arena), *arg))
                .sum::<f64>()
                + order_by.len() as f64
        }
    }
}

fn is_passthrough_project(
    arena: Option<&ScalarArena>,
    project: &super::operator::ProjectOp,
) -> bool {
    let Some(arena) = arena else {
        return false;
    };
    project
        .items
        .iter()
        .all(|item| matches!(arena.node(item.expr), ScalarNode::ColumnRef(_)))
}

fn scalar_list_complexity(arena: Option<&ScalarArena>, exprs: &[ScalarId]) -> f64 {
    exprs
        .iter()
        .map(|expr| scalar_complexity(arena, *expr))
        .sum::<f64>()
        .max(1.0)
}

fn estimate_hash_join_cost(input: &CostInput<'_>, join: &PhysicalHashJoinOp) -> CostEstimate {
    let probe_stats = input
        .child_stats
        .get(join.build_side.probe_ordinal())
        .copied();
    let build_stats = input
        .child_stats
        .get(join.build_side.input_ordinal())
        .copied();
    let probe_rows = probe_stats.map(cost_row_count).unwrap_or(1.0);
    let build_rows = build_stats.map(cost_row_count).unwrap_or(1.0);
    let output_size = safe_compute_size(input.own_stats);
    let key_factor = (join.condition.keys().len() as f64).max(1.0);

    let is_broadcast = match input.alt_kind {
        PropertyAlternativeKind::BroadcastJoin => true,
        PropertyAlternativeKind::ShuffleJoin | PropertyAlternativeKind::SingletonJoin => false,
        PropertyAlternativeKind::Default => match join.distribution {
            JoinDistribution::Broadcast => true,
            JoinDistribution::Shuffle
            | JoinDistribution::Colocate
            | JoinDistribution::Singleton => false,
            JoinDistribution::Unknown => {
                panic!("unknown join distribution should be resolved before costing")
            }
        },
    };
    let copies = if is_broadcast {
        input.options.backend_factor
    } else {
        1.0
    };
    let key_cpu = key_factor * input.options.hash_cost_factor;
    let base = (probe_rows + build_rows) * key_cpu + output_size;
    // Residuals are evaluated per match on the probe path, once across the cluster.
    let residual = if join.condition.residual().is_some() {
        (NON_EQUI_JOIN_COST_PENALTY - 1.0) * base
    } else {
        0.0
    };
    let hash =
        estimated_build_hash_table_bytes(build_stats.unwrap_or(input.own_stats), input.options);
    CostEstimate {
        cpu_cost: finite_non_negative_cost(base + (copies - 1.0) * build_rows * key_cpu + residual),
        memory_cost: finite_non_negative_cost(hash * copies),
        network_cost: 0.0,
        known: KnownCosts {
            cpu: probe_stats.is_none_or(Statistics::rows_known)
                && build_stats.is_none_or(Statistics::rows_known)
                && input.own_stats.bytes_known(),
            memory: build_stats.unwrap_or(input.own_stats).bytes_known(),
            network: true,
        },
    }
}

fn estimate_nested_loop_join_cost(input: &CostInput<'_>) -> CostEstimate {
    let left_rows = input
        .child_stats
        .first()
        .map(|stats| cost_row_count(stats))
        .unwrap_or_else(|| cost_row_count(input.own_stats));
    let right_rows = input
        .child_stats
        .get(1)
        .map(|stats| cost_row_count(stats))
        .unwrap_or(1.0);
    let build_size = input
        .child_stats
        .get(1)
        .map(|stats| safe_compute_size(stats))
        .unwrap_or(0.0);
    let right_known = input
        .child_stats
        .get(1)
        .is_none_or(|stats| stats.rows_known());
    CostEstimate {
        cpu_cost: finite_non_negative_cost(
            left_rows * right_rows * cost_row_width(input.own_stats) * NEST_LOOP_COST_PENALTY,
        ),
        memory_cost: finite_non_negative_cost(build_size),
        network_cost: 0.0,
        known: KnownCosts {
            cpu: child_rows_known(input, 0) && right_known,
            memory: input
                .child_stats
                .get(1)
                .is_none_or(|stats| stats.bytes_known()),
            network: true,
        },
    }
}

fn estimate_aggregate_cost(input: &CostInput<'_>, agg: &PhysicalHashAggregateOp) -> CostEstimate {
    let input_size = input
        .child_stats
        .first()
        .map(|stats| safe_compute_size(stats))
        .unwrap_or_else(|| safe_compute_size(input.own_stats));
    let phase_factor = match agg.mode {
        AggMode::Single => 1.0,
        AggMode::Local => 0.5,
        AggMode::Global | AggMode::DistinctGlobal | AggMode::DistinctLocal => 0.3,
    };
    CostEstimate {
        cpu_cost: finite_non_negative_cost(
            input_size * phase_factor * input.options.aggregate_cost_factor,
        ),
        memory_cost: safe_compute_size(input.own_stats),
        network_cost: 0.0,
        known: input_cpu_own_memory(input),
    }
}

pub(crate) fn estimate_distribution_cost_estimate(
    target: &DistributionSpec,
    stats: &Statistics,
    options: &CostOptions,
) -> CostEstimate {
    let size = safe_compute_size(stats);
    CostEstimate {
        cpu_cost: finite_non_negative_cost(options.exchange_startup_cost),
        memory_cost: finite_non_negative_cost(size * 0.05),
        network_cost: finite_non_negative_cost(
            size * if matches!(target, DistributionSpec::Broadcast) {
                options.backend_factor
            } else {
                1.0
            },
        ),
        known: KnownCosts {
            cpu: true,
            memory: stats.bytes_known(),
            network: stats.bytes_known(),
        },
    }
}

pub(crate) fn estimate_sort_cost_estimate(
    stats: &Statistics,
    options: &CostOptions,
) -> CostEstimate {
    let rows = cost_row_count(stats);
    CostEstimate {
        cpu_cost: finite_non_negative_cost(rows * rows.log2().max(1.0) * options.sort_cost_factor),
        memory_cost: safe_compute_size(stats),
        network_cost: 0.0,
        known: KnownCosts {
            cpu: stats.rows_known(),
            memory: stats.bytes_known(),
            network: true,
        },
    }
}

/// Whether the row count a formula reads from one input has a base. Formulas
/// fall back to the operator's own statistics when that input is absent.
fn child_rows_known(input: &CostInput<'_>, ordinal: usize) -> bool {
    input
        .child_stats
        .get(ordinal)
        .copied()
        .unwrap_or(input.own_stats)
        .rows_known()
}

/// Unary operators that read their input once and hold their own output.
fn input_cpu_own_memory(input: &CostInput<'_>) -> KnownCosts {
    KnownCosts {
        cpu: child_rows_known(input, 0),
        memory: input.own_stats.bytes_known(),
        network: true,
    }
}

/// Price the executable stages, independently of whether the partial was
/// introduced in the memo or will be attached during fragment construction.
pub(crate) fn distributed_topn_cost(
    input: &CostInput<'_>,
    topn: &super::operator::TopNOp,
    workers: Option<f64>,
) -> CostEstimate {
    use super::operator::TopNPhase;
    let stats = input.child_stats[0];
    let rows = cost_row_count(stats);
    let width = cost_row_width(stats);
    let prefix = topn
        .limit
        .filter(|_| !topn.with_ties)
        .map_or(rows, |k| k as f64 + topn.offset.unwrap_or(0) as f64);
    let final_request = topn.phase == TopNPhase::Final;
    let paired = final_request && topn.is_split;
    // With no observed worker count, the existing cluster cost profile
    // supplies only a planning estimate. Do not turn it into a row bound.
    let producers = workers.unwrap_or(input.options.backend_factor);
    let candidates = rows.min(prefix * producers).max(1.);
    let mut cost = if paired {
        CostEstimate::default()
    } else {
        CostEstimate {
            cpu_cost: rows
                * rows.min(prefix).max(1.).log2().max(1.)
                * input.options.topn_cost_factor,
            memory_cost: candidates * width,
            network_cost: 0.,
            known: KnownCosts {
                cpu: stats.rows_known(),
                memory: stats.bytes_known(),
                network: true,
            },
        }
    };
    if final_request && topn.with_ties {
        // The gather feeds a rank-based final TopN. All candidates may tie.
        let mut receiver = compute_cost_estimate(input);
        receiver.network_cost = candidates * width;
        receiver.known.network = stats.bytes_known();
        cost = cost.add_sanitized(&receiver);
    } else if final_request {
        let heads = candidates.min(producers).max(1.);
        let consumed = candidates.min(prefix);
        let bytes = candidates * width;
        let transfer_and_merge = CostEstimate {
            // The fused receiver builds one cursor per declared source,
            // then advances the active heads. Charge that startup here,
            // rather than the fixed penalty for a standalone redistribution
            // enforcer. Candidate bytes still cross this edge exactly once.
            cpu_cost: (producers + consumed * heads.log2().max(1.))
                * input.options.topn_cost_factor
                + cost_row_count(input.own_stats) * 0.001,
            memory_cost: heads * width + bytes * 0.05,
            network_cost: bytes,
            known: KnownCosts {
                cpu: stats.rows_known() && input.own_stats.rows_known(),
                memory: stats.bytes_known(),
                network: stats.bytes_known(),
            },
        };
        cost = cost.add_sanitized(&transfer_and_merge);
    }
    cost.sanitized()
}

pub(crate) fn compute_cost_estimate(input: &CostInput<'_>) -> CostEstimate {
    match input.op {
        Operator::PhysicalScan(scan) => estimate_scan_cost_estimate(input, scan),
        Operator::PhysicalFilter(filter) => {
            let input_rows = input
                .child_stats
                .first()
                .map(|stats| cost_row_count(stats))
                .unwrap_or_else(|| cost_row_count(input.own_stats));
            let complexity = scalar_complexity(input.scalars, filter.predicate);
            CostEstimate {
                cpu_cost: finite_non_negative_cost(
                    input_rows * complexity * input.options.predicate_cost_factor,
                ),
                memory_cost: safe_compute_size(input.own_stats) * 0.05,
                network_cost: 0.0,
                known: input_cpu_own_memory(input),
            }
        }
        Operator::PhysicalProject(project) => {
            let input_rows = input
                .child_stats
                .first()
                .map(|stats| cost_row_count(stats))
                .unwrap_or_else(|| cost_row_count(input.own_stats));
            let exprs: Vec<_> = project.items.iter().map(|item| item.expr).collect();
            let passthrough = is_passthrough_project(input.scalars, project);
            let memory_cost = if passthrough {
                0.0
            } else {
                safe_compute_size(input.own_stats) * 0.02
            };
            CostEstimate {
                cpu_cost: finite_non_negative_cost(
                    input_rows
                        * scalar_list_complexity(input.scalars, &exprs)
                        * input.options.projection_cost_factor,
                ),
                memory_cost,
                network_cost: 0.0,
                known: KnownCosts {
                    cpu: child_rows_known(input, 0),
                    memory: passthrough || input.own_stats.bytes_known(),
                    network: true,
                },
            }
        }
        Operator::PhysicalSort(_) => {
            let stats = input
                .child_stats
                .first()
                .copied()
                .unwrap_or(input.own_stats);
            let mut estimate = estimate_sort_cost_estimate(stats, input.options);
            estimate.memory_cost = safe_compute_size(input.own_stats);
            estimate.known = input_cpu_own_memory(input);
            estimate
        }
        Operator::PhysicalTopN(topn) => {
            let input_stats = input
                .child_stats
                .first()
                .copied()
                .unwrap_or(input.own_stats);
            let rows = cost_row_count(input_stats);
            let prefix = topn
                .limit
                .filter(|_| !topn.with_ties)
                .map(|k| k as f64 + topn.offset.unwrap_or(0) as f64);
            let held = prefix.map_or(rows, |k| k.min(rows).max(1.));
            // A saturated heap reads the finite prefix and the source width.
            // An unsaturated or unbounded heap also depends on source rows.
            let known_memory = input_stats.bytes_known()
                || (prefix.is_some_and(|k| k <= rows) && input_stats.payload_width_known());
            CostEstimate {
                cpu_cost: finite_non_negative_cost(
                    rows * held.log2().max(1.0) * input.options.topn_cost_factor,
                ),
                memory_cost: finite_non_negative_cost(held * cost_row_width(input_stats)),
                network_cost: 0.0,
                known: KnownCosts {
                    cpu: input_stats.rows_known(),
                    memory: known_memory,
                    network: true,
                },
            }
        }
        Operator::PhysicalLimit(_) | Operator::PhysicalAssertOneRow(_) => CostEstimate {
            cpu_cost: finite_non_negative_cost(cost_row_count(input.own_stats) * 0.001),
            memory_cost: 0.0,
            network_cost: 0.0,
            known: KnownCosts {
                cpu: input.own_stats.rows_known(),
                ..KnownCosts::ALL
            },
        },
        Operator::PhysicalHashJoin(join) => estimate_hash_join_cost(input, join),
        Operator::PhysicalNestLoopJoin(_) => estimate_nested_loop_join_cost(input),
        Operator::PhysicalHashAggregate(agg) => estimate_aggregate_cost(input, agg),
        Operator::PhysicalDistribution(exchange) => {
            estimate_distribution_cost_estimate(&exchange.spec, input.own_stats, input.options)
        }
        _ => {
            let legacy_cost = compute_cost(input.op, input.own_stats, input.child_stats);
            let cpu_weight =
                if input.options.cpu_weight.is_finite() && input.options.cpu_weight > 0.0 {
                    input.options.cpu_weight.min(MAX_FINITE_COST)
                } else {
                    0.0
                };
            let legacy_cost =
                sanitize_legacy_fallback_cost(legacy_cost, input.own_stats, input.child_stats);
            let cpu_cost = if cpu_weight > 0.0 {
                finite_non_negative_cost(legacy_cost / cpu_weight)
            } else {
                0.0
            };
            CostEstimate {
                // Generic fallback stores the legacy scalar total as CPU-equivalent
                // cost until the operator gets a real dimensional kernel.
                cpu_cost,
                memory_cost: 0.0,
                network_cost: 0.0,
                known: KnownCosts {
                    cpu: input.own_stats.rows_known()
                        && input.child_stats.iter().all(|stats| stats.rows_known()),
                    ..KnownCosts::ALL
                },
            }
        }
    }
}

#[cfg(test)]
mod tests;
