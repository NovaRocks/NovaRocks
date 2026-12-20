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
//! Provides a single `compute_cost` function that estimates the self-cost of
//! a physical operator (not including children).  The formulas are aligned with
//! StarRocks conventions and the existing `optimizer/cost.rs` model.

use super::memo::TotalCost;
use super::operator::{
    AggMode, JoinDistribution, Operator, PhysicalHashAggregateOp, PhysicalHashJoinOp, ScanOp,
};
use super::property::{DistributionSpec, PhysicalPropertySet};
use super::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::common::JoinKind;
use crate::optimizer::derive::PropertyAlternativeKind;
use crate::optimizer::statistics::{
    CostEstimate, DEFAULT_CPU_COST_WEIGHT, DEFAULT_MEMORY_COST_WEIGHT, DEFAULT_NETWORK_COST_WEIGHT,
    MAX_FINITE_COST, Statistics, TableStatistics, finite_non_negative_dimension,
};
use crate::optimizer::stats_input::OptimizerStatsInput;

/// Network transfer multiplier applied to data that crosses node boundaries.
/// Single source of truth: `derive` imports this constant.
pub(crate) const NETWORK_COST: f64 = 1.5;
/// Fixed startup cost for distribution/exchange operators and enforcers.
/// Exchange setup and sender synchronization are visible for tiny joins,
/// especially in debug builds, so a pure byte cost makes small shuffles look
/// unrealistically cheap. Single source of truth: `derive::estimate_enforcer_cost`
/// imports this constant (and waives it for ShuffleAgg pre-aggregation shuffles).
pub(crate) const DISTRIBUTION_STARTUP_COST: f64 = 16.0 * 1024.0 * 1024.0;

/// Penalty multiplier for cross joins (matches StarRocks `CROSS_JOIN_COST_PENALTY`).
const CROSS_JOIN_COST_PENALTY: f64 = 10.0;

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
    pub child_outputs: &'a [&'a PhysicalPropertySet],
    pub required_output: &'a PhysicalPropertySet,
    pub alt_kind: &'a PropertyAlternativeKind,
    pub scalars: Option<&'a ScalarArena>,
    pub stats_input: Option<&'a OptimizerStatsInput>,
    pub options: &'a CostOptions,
}

/// Estimate the self-cost of a single operator.
///
/// `own_stats`   — output statistics of the operator itself.
/// `child_stats` — output statistics of each child, in order
///                  (probe/left first, build/right second for joins).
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
        // Apply and IMV markers are eliminated before costing; unreachable here.
        | Operator::LogicalApply(_)
        | Operator::LogicalImvDelta(_)
        | Operator::LogicalImvVersion(_) => 0.0,

        // ------------------------------------------------------------------
        // Physical operators
        // ------------------------------------------------------------------
        Operator::PhysicalScan(scan) => scan_cost_size(scan, own_stats),

        Operator::PhysicalFilter(_) => own_stats.output_row_count * own_stats.avg_row_size() * 0.01,

        Operator::PhysicalProject(_) => own_stats.output_row_count * 0.01,

        Operator::PhysicalHashJoin(j) => {
            let probe_size = child_stats
                .get(j.build_side.probe_ordinal())
                .map(|s| s.compute_size())
                .unwrap_or(0.0);
            let build_size = child_stats
                .get(j.build_side.input_ordinal())
                .map(|s| s.compute_size())
                .unwrap_or(0.0);

            let base_cost = match j.distribution {
                JoinDistribution::Shuffle => (build_size + probe_size) * NETWORK_COST + probe_size,
                JoinDistribution::Broadcast => build_size * NETWORK_COST + probe_size,
                JoinDistribution::Colocate => probe_size,
                JoinDistribution::Singleton => probe_size,
                JoinDistribution::Unknown => {
                    panic!("unknown join distribution should be resolved before costing")
                }
            };

            // Apply cross join penalty (StarRocks: getCrossJoinCostPenalty = 10).
            let cost_after_cross = if j.join_type == JoinKind::Cross {
                base_cost * CROSS_JOIN_COST_PENALTY
            } else {
                base_cost
            };

            // Apply non-equi join penalty: if the join has a residual
            // other_condition, hash probing is less efficient (StarRocks:
            // EXECUTE_COST_PENALTY = 100).
            if j.condition.residual().is_some() {
                cost_after_cross * NON_EQUI_JOIN_COST_PENALTY
            } else {
                cost_after_cross
            }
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

        Operator::PhysicalDistribution(_) => {
            DISTRIBUTION_STARTUP_COST + own_stats.compute_size() * NETWORK_COST
        }

        Operator::PhysicalLimit(_) => 0.01,

        Operator::PhysicalAssertOneRow(_) => 0.01,

        Operator::PhysicalCTEAnchor(_) => 0.0,

        // Window, Repeat, Union, Intersect, Except, Values, GenerateSeries,
        // and CTE operators use a lightweight default.
        Operator::PhysicalWindow(_)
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
/// Fraction of the per-query budget a single broadcast build hash table may use.
const BUILD_HASH_TABLE_MEM_FRACTION: f64 = 0.5;
/// CI distributed baseline backend count (1 FE + 3 BE). NOT a standalone assumption.
const DEFAULT_EFFECTIVE_BACKEND_COUNT: f64 = 3.0;

/// Cluster/resource snapshot the cost kernel uses to normalize broadcast risk
/// into real resource units. All `f64` to match `CostOptions` (hot-path, no cast).
/// Populated at the engine boundary from the live BE registry; the cost formulas
/// must NEVER read a global registry directly (keeps cost free of hidden state).
#[derive(Clone, Debug)]
pub(crate) struct ClusterResourceProfile {
    /// Real BE count (live BE registry snapshot); clamped `>= 1.0` at use sites.
    /// Replaces the hardcoded `backend_factor=3.0`. CI baseline = 3.
    pub effective_backend_count: f64,
    /// LAYER 1 per-node OOM floor denominator.
    pub per_node_build_memory_budget_bytes: f64,
    /// Planning-time per-query memory limit (StarRocks maxExecMemByte analog).
    pub query_mem_limit_bytes: f64,
    /// LAYER 2 cluster-wide broadcast network floor (finite default, NOT INF).
    pub cluster_broadcast_network_budget_bytes: f64,
}

impl Default for ClusterResourceProfile {
    fn default() -> Self {
        let backends = DEFAULT_EFFECTIVE_BACKEND_COUNT;
        let per_node = DEFAULT_QUERY_MEM_LIMIT_BYTES * BUILD_HASH_TABLE_MEM_FRACTION;
        Self {
            effective_backend_count: backends,
            per_node_build_memory_budget_bytes: per_node,
            query_mem_limit_bytes: DEFAULT_QUERY_MEM_LIMIT_BYTES,
            cluster_broadcast_network_budget_bytes: per_node,
        }
    }
}

impl ClusterResourceProfile {
    pub(crate) fn apply_query_mem_limit_bytes(&mut self, query_mem_limit_bytes: f64) {
        let query_mem_limit_bytes =
            normalized_positive_bytes(query_mem_limit_bytes, DEFAULT_QUERY_MEM_LIMIT_BYTES);
        let per_node =
            finite_non_negative_cost(query_mem_limit_bytes * BUILD_HASH_TABLE_MEM_FRACTION);
        self.query_mem_limit_bytes = query_mem_limit_bytes;
        self.per_node_build_memory_budget_bytes = per_node;
        self.cluster_broadcast_network_budget_bytes = per_node;
    }
}

#[derive(Clone, Debug)]
pub(crate) struct CostOptions {
    pub cpu_weight: f64,
    pub memory_weight: f64,
    pub network_weight: f64,
    pub backend_factor: f64,
    /// Cluster/resource snapshot used by broadcast feasibility and hash-join
    /// costing. `backend_factor` remains a cached projection for older callers.
    pub profile: ClusterResourceProfile,
    pub hash_table_per_row_overhead_bytes: f64,
    pub hash_table_load_factor: f64,
    pub risk_multiplier_fallback: f64,
    pub risk_multiplier_estimated: f64,
    pub risk_multiplier_exact: f64,
    pub risk_multiplier_measured: f64,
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
            backend_factor: 3.0,
            profile: ClusterResourceProfile::default(),
            hash_table_per_row_overhead_bytes: 16.0,
            hash_table_load_factor: 0.75,
            risk_multiplier_fallback: 4.0,
            risk_multiplier_estimated: 2.0,
            risk_multiplier_exact: 1.0,
            risk_multiplier_measured: 1.0,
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
        profile.per_node_build_memory_budget_bytes =
            finite_non_negative_cost(profile.per_node_build_memory_budget_bytes);
        profile.cluster_broadcast_network_budget_bytes =
            finite_non_negative_cost(profile.per_node_build_memory_budget_bytes);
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
    if stats.column_statistics.is_empty() {
        return DEFAULT_ROW_WIDTH;
    }

    let mut total = 0.0;
    for column in stats.column_statistics.values() {
        let width = column.average_row_size;
        let contribution = if width.is_finite() {
            if width > 0.0 {
                finite_non_negative_cost(width)
            } else {
                DEFAULT_ROW_WIDTH
            }
        } else if width.is_infinite() && width.is_sign_positive() {
            return MAX_FINITE_COST;
        } else {
            DEFAULT_ROW_WIDTH
        };

        total = finite_non_negative_cost(total + contribution);
        if total >= MAX_FINITE_COST {
            return MAX_FINITE_COST;
        }
    }
    total
}

fn safe_compute_size(stats: &Statistics) -> f64 {
    finite_non_negative_cost(cost_row_count(stats) * cost_row_width(stats))
}

/// Degenerate "build size unknown" detector. Triggers on the magnitude axis
/// (non-finite/<=0/overflow) AND on NovaRocks' real fabricated-default
/// fingerprint (Fallback confidence + empty column_statistics), because the
/// fallback constructors and CTE/scan missing-stats paths replace truly unknown
/// tables with a finite default magnitude + Fallback confidence. Without the
/// fingerprint arm the magnitude-only check is dead code. Trino: unknown ->
/// partitioned.
pub(crate) fn build_size_is_uninformative(build_stats: &Statistics) -> bool {
    let rows = build_stats.output_row_count;
    if !rows.is_finite() || rows <= 0.0 || safe_compute_size(build_stats) >= MAX_FINITE_COST {
        return true;
    }
    build_stats.row_count_confidence == crate::optimizer::statistics::Confidence::Fallback
        && build_stats.column_statistics.is_empty()
}

/// Estimated per-node memory of the broadcast build hash table. This feeds the
/// LAYER 1 floor and the hash-join memory dimension; network terms use raw
/// build bytes.
/// `payload / load_factor + rows * per_row_overhead`. The per-row term (16B =
/// 4x Vec<u32> in JoinHashTable) is what makes a narrow build correctly
/// expensive, dissolving the old narrow-build exception.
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

/// Dimensionless inflation factor applied to the estimated build hash-table
/// bytes BEFORE the LAYER 1 feasibility check. Feasibility-only — it does NOT
/// enter LAYER 2 cost (that would double-count and degrade into a soft gate).
/// Anchored at Exact=1.0, monotone non-increasing as confidence rises.
pub(crate) fn confidence_risk_multiplier(
    confidence: crate::optimizer::statistics::Confidence,
    options: &CostOptions,
) -> f64 {
    use crate::optimizer::statistics::Confidence;
    let multiplier = match confidence {
        Confidence::Fallback => options.risk_multiplier_fallback,
        Confidence::Estimated => options.risk_multiplier_estimated,
        Confidence::Exact => options.risk_multiplier_exact,
        Confidence::Measured => options.risk_multiplier_measured,
    };
    if multiplier.is_finite() && multiplier > 0.0 {
        multiplier
    } else {
        1.0
    }
}

#[allow(dead_code)] // BC-1 Phase 1 staged until search.rs consumes broadcast feasibility.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BroadcastRejectReason {
    /// `risk_adj_build_bytes` exceeds the per-node memory budget (LAYER 1).
    PerNodeMemory,
    /// `risk_adj_fanout_bytes` exceeds the cluster network budget (LAYER 2).
    ClusterNetwork,
    /// Build size unknown (fabricated default stats) -> partitioned.
    UninformativeSize,
}

#[allow(dead_code)] // BC-1 Phase 1 staged until search.rs consumes broadcast feasibility.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BroadcastFeasibility {
    pub(crate) feasible: bool,
    pub(crate) build_bytes: f64,
    pub(crate) hash_table_bytes: f64,
    pub(crate) effective_backend_count: f64,
    pub(crate) risk_multiplier: f64,
    pub(crate) risk_adj_build_bytes: f64,
    pub(crate) risk_adj_fanout_bytes: f64,
    pub(crate) reject_reason: Option<BroadcastRejectReason>,
}

/// LAYER 1 hard feasibility floor. Per-node memory floor NEVER divides by the
/// backend count (broadcast materializes the full build on every node) plus a
/// cluster network fanout floor. Confidence enters only here, never in cost.
#[allow(dead_code)] // BC-1 Phase 1 staged until search.rs consumes broadcast feasibility.
pub(crate) fn broadcast_is_feasible(
    _probe_stats: &Statistics,
    build_stats: &Statistics,
    options: &CostOptions,
) -> BroadcastFeasibility {
    let backends = normalized_effective_backend_count(options.profile.effective_backend_count);
    let raw = safe_compute_size(build_stats);
    let risk_mult = confidence_risk_multiplier(build_stats.row_count_confidence, options);
    let ht_bytes = estimated_build_hash_table_bytes(build_stats, options);

    if build_size_is_uninformative(build_stats) {
        return BroadcastFeasibility {
            feasible: false,
            build_bytes: raw,
            hash_table_bytes: ht_bytes,
            effective_backend_count: backends,
            risk_multiplier: risk_mult,
            risk_adj_build_bytes: finite_non_negative_cost(ht_bytes * risk_mult),
            risk_adj_fanout_bytes: finite_non_negative_cost(raw * backends * risk_mult),
            reject_reason: Some(BroadcastRejectReason::UninformativeSize),
        };
    }

    // LAYER 1 (per-node memory): NO backend divisor — full build per node.
    let risk_adj_build_bytes = finite_non_negative_cost(ht_bytes * risk_mult);
    // LAYER 2 (cluster network): charge raw bytes * backend count * risk against
    // a fixed cluster-wide budget. The budget intentionally does not scale with
    // backend count; otherwise fanout cancels out and the network floor is dead.
    let risk_adj_fanout_bytes = finite_non_negative_cost(raw * backends * risk_mult);

    let mem_ok = risk_adj_build_bytes <= options.profile.per_node_build_memory_budget_bytes;
    let net_ok = risk_adj_fanout_bytes <= options.profile.cluster_broadcast_network_budget_bytes;

    let reject_reason = if !mem_ok {
        Some(BroadcastRejectReason::PerNodeMemory)
    } else if !net_ok {
        Some(BroadcastRejectReason::ClusterNetwork)
    } else {
        None
    };

    BroadcastFeasibility {
        feasible: mem_ok && net_ok,
        build_bytes: raw,
        hash_table_bytes: ht_bytes,
        effective_backend_count: backends,
        risk_multiplier: risk_mult,
        risk_adj_build_bytes,
        risk_adj_fanout_bytes,
        reject_reason,
    }
}

/// EXPLAIN-facing broadcast decision. Single source of truth: produced only by
/// `broadcast_decision`. None for non-hash-join / non-broadcast / no-build nodes.
#[allow(dead_code)] // BC-1 Phase 2 staged until distributed_build consumes broadcast decisions.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BroadcastDecision {
    pub feasible: bool,
    pub forced: bool,
    pub build_bytes: f64,
    pub hash_table_bytes: f64,
    pub effective_backend_count: f64,
    pub risk_adj_fanout_bytes: f64,
    pub per_node_budget_bytes: f64,
    pub cluster_network_budget_bytes: f64,
    pub risk_multiplier: f64,
    pub reject_reason: Option<BroadcastRejectReason>,
}

/// Produce the broadcast decision for EXPLAIN. Only fires for a hash join with
/// a build child under the BroadcastJoin alternative (or Default+Broadcast).
#[allow(dead_code)] // BC-1 Phase 2 staged until distributed_build consumes broadcast decisions.
pub(crate) fn broadcast_decision(input: &CostInput<'_>) -> Option<BroadcastDecision> {
    let join = match input.op {
        Operator::PhysicalHashJoin(join) => join,
        _ => return None,
    };
    let is_broadcast = match input.alt_kind {
        PropertyAlternativeKind::BroadcastJoin => true,
        PropertyAlternativeKind::ShuffleJoin | PropertyAlternativeKind::SingletonJoin => false,
        PropertyAlternativeKind::Default => {
            matches!(join.distribution, JoinDistribution::Broadcast)
        }
    };
    if !is_broadcast {
        return None;
    }

    let build_stats = input
        .child_stats
        .get(join.build_side.input_ordinal())
        .copied()?;
    let probe_stats = input
        .child_stats
        .get(join.build_side.probe_ordinal())
        .copied()
        .unwrap_or(build_stats);
    let feas = broadcast_is_feasible(probe_stats, build_stats, input.options);
    let forced = broadcast_decision_is_forced(join, input);

    Some(BroadcastDecision {
        feasible: feas.feasible,
        forced,
        build_bytes: feas.build_bytes,
        hash_table_bytes: feas.hash_table_bytes,
        effective_backend_count: feas.effective_backend_count,
        risk_adj_fanout_bytes: feas.risk_adj_fanout_bytes,
        per_node_budget_bytes: input.options.profile.per_node_build_memory_budget_bytes,
        cluster_network_budget_bytes: input.options.profile.cluster_broadcast_network_budget_bytes,
        risk_multiplier: feas.risk_multiplier,
        reject_reason: feas.reject_reason,
    })
}

fn broadcast_decision_is_forced(join: &PhysicalHashJoinOp, input: &CostInput<'_>) -> bool {
    if matches!(
        join.join_type,
        JoinKind::NullAwareLeftAnti | JoinKind::LeftMark { .. }
    ) {
        return true;
    }
    let Some(scalars) = input.scalars else {
        return false;
    };
    let mut unresolved = join.clone();
    unresolved.distribution = JoinDistribution::Unknown;
    let unresolved_op = Operator::PhysicalHashJoin(unresolved);
    let alternatives = super::derive::derive_required_alternatives(
        &unresolved_op,
        scalars,
        input.required_output,
        input.child_stats.len(),
    );
    feasibility_is_advisory_only(&unresolved_op, &alternatives)
}

/// True when broadcast feasibility is advisory only for this operator: broadcast
/// is the only correct distribution, so an infeasible verdict must not prune
/// the alternative.
#[allow(dead_code)] // BC-1 Phase 1 staged until search.rs consumes advisory feasibility.
pub(crate) fn feasibility_is_advisory_only(
    op: &Operator,
    alternatives: &[super::derive::ChildRequirementAlternative],
) -> bool {
    match op {
        Operator::PhysicalHashJoin(join) => {
            join.join_type == JoinKind::NullAwareLeftAnti
                || (!alternatives.is_empty()
                    && alternatives
                        .iter()
                        .all(|alt| alt.kind == PropertyAlternativeKind::BroadcastJoin))
        }
        _ => false,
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
        .map(|stat| stat.average_row_size)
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
        .and_then(TableStatistics::try_from_base_stats_with_confidence)
        .map(|(stats, _)| stats)
}

fn scan_input_cost_size(scan: &ScanOp, input: &CostInput<'_>) -> f64 {
    if let Some(bytes) = input
        .stats_input
        .and_then(|stats| stats.query_stats().file_bytes(scan.stats_ref?))
    {
        return finite_non_negative_cost(bytes as f64);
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
    CostEstimate {
        cpu_cost: finite_non_negative_cost(payload_cost + predicate_cost),
        memory_cost: 0.0,
        network_cost: 0.0,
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
            order_by,
            ..
        } => {
            4.0 + args
                .iter()
                .chain(partition_by.iter())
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

fn child_output_is_hash_partitioned(output: Option<&&PhysicalPropertySet>) -> bool {
    matches!(
        output.map(|properties| &properties.distribution),
        Some(DistributionSpec::HashPartitioned { .. })
    )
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
    let probe_size = probe_stats.map(safe_compute_size).unwrap_or(0.0);
    let build_size = build_stats.map(safe_compute_size).unwrap_or(0.0);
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
    let is_shuffle = match input.alt_kind {
        PropertyAlternativeKind::ShuffleJoin => true,
        PropertyAlternativeKind::BroadcastJoin | PropertyAlternativeKind::SingletonJoin => false,
        PropertyAlternativeKind::Default => match join.distribution {
            JoinDistribution::Shuffle => true,
            JoinDistribution::Broadcast
            | JoinDistribution::Colocate
            | JoinDistribution::Singleton => false,
            JoinDistribution::Unknown => {
                panic!("unknown join distribution should be resolved before costing")
            }
        },
    };

    let mut cpu_cost = finite_non_negative_cost(
        (probe_rows + build_rows) * key_factor * input.options.hash_cost_factor + output_size,
    );
    let backends =
        normalized_effective_backend_count(input.options.profile.effective_backend_count);
    let build_hash =
        estimated_build_hash_table_bytes(build_stats.unwrap_or(input.own_stats), input.options);
    let fanout = (backends - 1.0).max(0.0);
    let mut memory_cost = if is_broadcast {
        finite_non_negative_cost(build_hash * backends)
    } else if is_shuffle {
        finite_non_negative_cost(build_hash / backends)
    } else {
        build_hash
    };
    let network_cost = if is_broadcast {
        finite_non_negative_cost(build_size * fanout)
    } else if is_shuffle {
        if backends <= 1.0
            || (child_output_is_hash_partitioned(input.child_outputs.first())
                && child_output_is_hash_partitioned(input.child_outputs.get(1)))
        {
            0.0
        } else {
            finite_non_negative_cost(probe_size + build_size)
        }
    } else {
        0.0
    };

    if join.join_type == JoinKind::Cross {
        cpu_cost = finite_non_negative_cost(cpu_cost * CROSS_JOIN_COST_PENALTY);
        memory_cost = finite_non_negative_cost(memory_cost * CROSS_JOIN_COST_PENALTY);
    }
    if join.condition.residual().is_some() {
        cpu_cost = finite_non_negative_cost(cpu_cost * NON_EQUI_JOIN_COST_PENALTY);
    }

    CostEstimate {
        cpu_cost,
        memory_cost,
        network_cost,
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
    CostEstimate {
        cpu_cost: finite_non_negative_cost(
            left_rows * right_rows * cost_row_width(input.own_stats) * NEST_LOOP_COST_PENALTY,
        ),
        memory_cost: finite_non_negative_cost(build_size),
        network_cost: 0.0,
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
    }
}

pub(crate) fn estimate_distribution_cost_estimate(
    stats: &Statistics,
    options: &CostOptions,
) -> CostEstimate {
    let size = safe_compute_size(stats);
    CostEstimate {
        cpu_cost: finite_non_negative_cost(options.exchange_startup_cost),
        memory_cost: finite_non_negative_cost(size * 0.05),
        network_cost: size,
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
    }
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
            }
        }
        Operator::PhysicalProject(project) => {
            let input_rows = input
                .child_stats
                .first()
                .map(|stats| cost_row_count(stats))
                .unwrap_or_else(|| cost_row_count(input.own_stats));
            let exprs: Vec<_> = project.items.iter().map(|item| item.expr).collect();
            let memory_cost = if is_passthrough_project(input.scalars, project) {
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
            estimate
        }
        Operator::PhysicalTopN(topn) => {
            let input_rows = input
                .child_stats
                .first()
                .map(|stats| cost_row_count(stats))
                .unwrap_or_else(|| cost_row_count(input.own_stats));
            let k = match (topn.limit, topn.offset) {
                (Some(limit), Some(offset)) => {
                    ((limit as f64) + (offset as f64)).min(input_rows).max(1.0)
                }
                (Some(limit), None) => (limit as f64).min(input_rows).max(1.0),
                _ => input_rows,
            };
            CostEstimate {
                cpu_cost: finite_non_negative_cost(
                    input_rows * k.log2().max(1.0) * input.options.topn_cost_factor,
                ),
                memory_cost: safe_compute_size(input.own_stats),
                network_cost: 0.0,
            }
        }
        Operator::PhysicalLimit(_) | Operator::PhysicalAssertOneRow(_) => CostEstimate {
            cpu_cost: finite_non_negative_cost(cost_row_count(input.own_stats) * 0.001),
            memory_cost: 0.0,
            network_cost: 0.0,
        },
        Operator::PhysicalHashJoin(join) => estimate_hash_join_cost(input, join),
        Operator::PhysicalNestLoopJoin(_) => estimate_nested_loop_join_cost(input),
        Operator::PhysicalHashAggregate(agg) => estimate_aggregate_cost(input, agg),
        Operator::PhysicalDistribution(_) => {
            estimate_distribution_cost_estimate(input.own_stats, input.options)
        }
        _ => {
            // Keep the generic fallback independent from the public cost entrypoint.
            // Task 4 can then rebuild that entrypoint on CostInput without recursion.
            let legacy_cost = compute_legacy_cost_with_properties(
                input.op,
                input.own_stats,
                input.child_stats,
                input.child_outputs,
                input.alt_kind,
                input.options,
            );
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
            }
        }
    }
}

#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
pub(crate) fn compute_cost_from_input(input: &CostInput<'_>) -> TotalCost {
    compute_cost_estimate(input).total_with_options(input.options)
}

fn compute_legacy_cost_with_properties(
    op: &Operator,
    own_stats: &Statistics,
    child_stats: &[&Statistics],
    child_outputs: &[&PhysicalPropertySet],
    alt_kind: &PropertyAlternativeKind,
    options: &CostOptions,
) -> TotalCost {
    match op {
        Operator::PhysicalHashJoin(join) => {
            let required_output = PhysicalPropertySet::any();
            let input = CostInput {
                op,
                own_stats,
                child_stats,
                child_outputs,
                required_output: &required_output,
                alt_kind,
                scalars: None,
                stats_input: None,
                options,
            };
            estimate_hash_join_cost(&input, join).total_with_options(options)
        }
        _ => compute_cost(op, own_stats, child_stats),
    }
}

#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
pub(crate) fn compute_cost_with_properties(
    op: &Operator,
    own_stats: &Statistics,
    child_stats: &[&Statistics],
    child_outputs: &[&PhysicalPropertySet],
    alt_kind: &PropertyAlternativeKind,
    options: &CostOptions,
) -> TotalCost {
    let required_output = PhysicalPropertySet::any();
    let input = CostInput {
        op,
        own_stats,
        child_stats,
        child_outputs,
        required_output: &required_output,
        alt_kind,
        scalars: None,
        stats_input: None,
        options,
    };
    compute_cost_from_input(&input)
}

#[cfg(test)]
mod tests;
