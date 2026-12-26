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

//! Top-down Cascades optimization with property enforcement.
//!
//! Implements the core Cascades search algorithm: for each (group, required_props)
//! pair, find the cheapest physical expression that satisfies the required
//! physical properties, recursively optimizing children and inserting enforcers
//! (PhysicalDistribution, PhysicalSort) when needed.

mod distribution;
use std::collections::{HashMap, HashSet};

use super::cost::{CostInput, CostOptions, compute_cost_estimate};
use super::derive::PropertyAlternativeKind;
use super::derive::hash_join::{PartitionKeyBinding, partition_key_bindings};
use super::memo::{GroupId, Memo, TotalCost};
#[cfg(test)]
use super::operator::*;
use super::property::*;
use super::statistics::CostEstimate;
#[cfg(test)]
use super::statistics::MAX_FINITE_COST;
use crate::compiler::SqlCompileError;
use crate::optimizer::stats_input::OptimizerStatsInput;
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};

pub(crate) use super::derive::EnforcerKind;

// ---------------------------------------------------------------------------
// Winner + Enforcer types
// ---------------------------------------------------------------------------

/// Records the best physical expression found for a (group, required_props) pair.
#[derive(Clone, Debug)]
pub(crate) struct Winner {
    #[allow(dead_code)]
    pub(crate) group_id: GroupId,
    /// Index into `group.physical_exprs`.
    pub(crate) expr_index: usize,
    pub(crate) cost_estimate: CostEstimate,
    pub(crate) operator_cost_estimate: CostEstimate,
    /// The operator and everything below it, without the enforcers that the
    /// parent's requirement adds on top.
    pub(crate) operator_cumulative_cost: CostEstimate,
    pub(crate) enforcer_cost_estimate: Option<CostEstimate>,
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "States in search tests why a broadcast was allowed"
        )
    )]
    pub(crate) operator_broadcast_decision: Option<super::cost::BroadcastDecision>,
    pub(crate) total_cost: TotalCost,
    /// If present, the winner needs an enforcer on top of the physical expr.
    pub(crate) enforcer: Option<EnforcerInfo>,
    /// The delivered layout. A sort enforcer changes only the ordering.
    pub(crate) output: PhysicalPropertySet,
    pub(crate) alt_kind: PropertyAlternativeKind,
    pub(crate) child_props: Vec<PhysicalPropertySet>,
    pub(crate) child_outputs: Vec<PhysicalPropertySet>,
    /// Request order and actual endpoints of the winning partitioned join.
    pub(crate) partition_keys: Box<[PartitionKeyBinding]>,
}

impl Winner {
    #[expect(
        clippy::too_many_arguments,
        reason = "These are distinct frozen SQL planning facts and grouping them would obscure the compiler boundary."
    )]
    pub(crate) fn new(
        group_id: GroupId,
        expr_index: usize,
        cost_estimate: CostEstimate,
        operator_cost_estimate: CostEstimate,
        operator_cumulative_cost: CostEstimate,
        enforcer_cost_estimate: Option<CostEstimate>,
        operator_broadcast_decision: Option<super::cost::BroadcastDecision>,
        cost_options: &CostOptions,
        enforcer: Option<EnforcerInfo>,
        output: PhysicalPropertySet,
        alt_kind: PropertyAlternativeKind,
        child_props: Vec<PhysicalPropertySet>,
        child_outputs: Vec<PhysicalPropertySet>,
        partition_keys: Box<[PartitionKeyBinding]>,
    ) -> Self {
        let total_cost = cost_estimate.total_with_options(cost_options);
        Self {
            group_id,
            expr_index,
            cost_estimate,
            operator_cost_estimate,
            operator_cumulative_cost,
            enforcer_cost_estimate,
            operator_broadcast_decision,
            total_cost,
            enforcer,
            output,
            alt_kind,
            child_props,
            child_outputs,
            partition_keys,
        }
    }

    #[cfg(test)]
    pub(crate) fn from_legacy_total(
        group_id: GroupId,
        expr_index: usize,
        total_cost: TotalCost,
        cost_options: &CostOptions,
        enforcer: Option<EnforcerInfo>,
        output: PhysicalPropertySet,
        alt_kind: PropertyAlternativeKind,
        child_props: Vec<PhysicalPropertySet>,
        child_outputs: Vec<PhysicalPropertySet>,
    ) -> Self {
        let cost_estimate = cost_estimate_for_total(total_cost, cost_options);
        let total_cost = if total_cost.is_finite() && total_cost > 0.0 {
            total_cost
        } else {
            0.0
        };
        // Compatibility bridge for legacy fixtures that still construct
        // winners from a scalar total.
        Self {
            group_id,
            expr_index,
            operator_cost_estimate: cost_estimate.clone(),
            operator_cumulative_cost: cost_estimate.clone(),
            cost_estimate,
            enforcer_cost_estimate: None,
            operator_broadcast_decision: None,
            total_cost,
            enforcer,
            output,
            alt_kind,
            child_props,
            child_outputs,
            partition_keys: Box::default(),
        }
    }

    pub(crate) fn infeasible(group_id: GroupId) -> Self {
        Self {
            group_id,
            expr_index: 0,
            cost_estimate: CostEstimate::default(),
            operator_cost_estimate: CostEstimate::default(),
            operator_cumulative_cost: CostEstimate::default(),
            enforcer_cost_estimate: None,
            operator_broadcast_decision: None,
            total_cost: f64::INFINITY,
            enforcer: None,
            output: PhysicalPropertySet::any(),
            alt_kind: PropertyAlternativeKind::Default,
            child_props: vec![],
            child_outputs: vec![],
            partition_keys: Box::default(),
        }
    }
}

/// Describes the enforcer node that must wrap the winner expression.
#[derive(Clone, Debug)]
pub(crate) struct EnforcerInfo {
    pub(crate) kind: EnforcerKind,
    /// Properties delivered by the chosen expression before this enforcer.
    pub(crate) child_props: PhysicalPropertySet,
}

// ---------------------------------------------------------------------------
// SearchContext
// ---------------------------------------------------------------------------

/// Memoized search state for the top-down Cascades optimization.
pub(crate) struct SearchContext<'a> {
    // Borrow the admitted request only while search is running. Winners and
    // memo facts retain no control, clock, cancellation or runtime authority.
    control: &'a dyn PureCompileControl,
    scan_restrictions: Option<&'a super::mv_read_consistency::ScanRestrictions>,
    /// (GroupId, PhysicalPropertySet) -> Winner
    pub(crate) winners: HashMap<(GroupId, PhysicalPropertySet), Winner>,
    pub(crate) stats_input: OptimizerStatsInput,
    pub(crate) cost_options: CostOptions,
    /// Set of (GroupId, PhysicalPropertySet) pairs currently being computed.
    /// Used to break mutual enforcer cycles: when group A's enforcer path
    /// recurses back into the same (group, props) that is already on the
    /// call stack, we return INFINITY instead of recursing infinitely.
    in_progress: HashSet<(GroupId, PhysicalPropertySet)>,
}

impl<'a> SearchContext<'a> {
    pub(crate) fn new(
        stats_input: OptimizerStatsInput,
        cost_options: CostOptions,
        control: &'a dyn PureCompileControl,
    ) -> Self {
        Self {
            control,
            scan_restrictions: None,
            winners: HashMap::new(),
            stats_input,
            cost_options,
            in_progress: HashSet::new(),
        }
    }

    pub(super) fn with_mv_scan_restrictions(
        mut self,
        restrictions: &'a super::mv_read_consistency::ScanRestrictions,
    ) -> Self {
        self.scan_restrictions = Some(restrictions);
        self
    }

    #[cfg(test)]
    pub(crate) fn new_for_test(stats_input: OptimizerStatsInput) -> Self {
        Self::new_with_options_for_test(stats_input, CostOptions::default())
    }

    #[cfg(test)]
    pub(crate) fn new_with_options_for_test(
        stats_input: OptimizerStatsInput,
        cost_options: CostOptions,
    ) -> Self {
        static CONTROL: std::sync::OnceLock<crate::compiler::SqlCompileControl> =
            std::sync::OnceLock::new();
        Self::new(
            stats_input,
            cost_options,
            CONTROL.get_or_init(crate::compiler::SqlCompileControl::unbounded),
        )
    }

    /// Top-down cost-based search for the cheapest plan in `group_id` that
    /// satisfies `required`.
    ///
    /// Returns the best cost found, or `f64::INFINITY` if no physical
    /// expression in the group can satisfy the requirement (even with
    /// enforcers).  This is not an error — some groups simply have no
    /// physical alternatives yet (e.g. unexpanded logical-only groups).
    /// Control failures remain typed errors and never become an infeasible cost.
    pub(crate) fn optimize_group(
        &mut self,
        memo: &Memo,
        group_id: GroupId,
        required: &PhysicalPropertySet,
    ) -> Result<TotalCost, SqlCompileError> {
        let mut work = CompileCheckpoints::try_new(self.control, CompilePhase::Validate)?;
        let cache_key = (group_id, required.clone());

        // 1. Check winner cache.
        if let Some(winner) = self.winners.get(&cache_key) {
            let total_cost = winner.total_cost;
            work.finish()?;
            return Ok(total_cost);
        }

        // 2. Cycle guard: if this (group, props) is already being computed on
        //    the call stack, we have a mutual enforcer cycle.  Return INFINITY
        //    so the caller treats this path as infeasible and picks another.
        if self.in_progress.contains(&cache_key) {
            work.finish()?;
            return Ok(f64::INFINITY);
        }
        self.in_progress.insert(cache_key.clone());

        let result = self.optimize_group_uncached(memo, group_id, required, &mut work);
        // An aborted search must not leave a fake enforcer cycle on retry.
        // Previously completed child winners remain valid independent facts.
        self.in_progress.remove(&cache_key);
        let winner = result?;
        work.finish()?;
        let total_cost = winner.total_cost;
        self.winners.insert(cache_key, winner);
        Ok(total_cost)
    }

    fn optimize_group_uncached(
        &mut self,
        memo: &Memo,
        group_id: GroupId,
        required: &PhysicalPropertySet,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Winner, SqlCompileError> {
        let group = &memo.groups[group_id];
        let num_physical = group.physical_exprs.len();

        // Groups with no physical exprs: return infinity (not an error).
        if num_physical == 0 {
            return Ok(Winner::infeasible(group_id));
        }

        let mut best_cost = f64::INFINITY;
        let mut best_cost_estimate = CostEstimate::default();
        let mut best_operator_cost_estimate = CostEstimate::default();
        let mut best_operator_cumulative_cost = CostEstimate::default();
        let mut best_enforcer_cost_estimate = None;
        let mut best_operator_broadcast_decision = None;
        let mut best_index: usize = 0;
        let mut best_enforcer: Option<EnforcerInfo> = None;
        let mut best_output = PhysicalPropertySet::any();
        let mut best_alt_kind = PropertyAlternativeKind::Default;
        let mut best_child_props = Vec::new();
        let mut best_child_outputs = Vec::new();
        let mut best_partition_keys = Box::default();

        // All equivalent forms share the group's output statistics. Join
        // cost also depends on the actual child groups of each form.
        let own_stats = stats_for_group(
            &memo.groups[group_id],
            memo,
            &self.stats_input,
            self.control,
        )?;

        let candidates = distribution::candidates(self, memo, group_id, required, work)?;
        for (expr_idx, alternatives) in candidates.into_iter().enumerate() {
            work.step()?;
            let expr = &memo.groups[group_id].physical_exprs[expr_idx];
            if let Some(restrictions) = self.scan_restrictions
                && let super::operator::Operator::PhysicalScan(scan) = &expr.op
                && restrictions.excludes(scan)
            {
                continue;
            }

            if alternatives.is_empty() {
                continue;
            }
            let mut child_stats_vec = Vec::with_capacity(expr.children.len());
            for &cg in &expr.children {
                work.step()?;
                child_stats_vec.push(stats_for_group(
                    &memo.groups[cg],
                    memo,
                    &self.stats_input,
                    self.control,
                )?);
            }
            let mut child_stats_refs = Vec::with_capacity(child_stats_vec.len());
            for stats in &child_stats_vec {
                work.step()?;
                child_stats_refs.push(stats);
            }

            for distribution::Candidate {
                requirement: alt,
                decision: operator_broadcast_decision,
            } in alternatives
            {
                work.step()?;
                let child_reqs = alt.child_props.clone();
                if child_reqs.len() != expr.children.len() {
                    continue;
                }

                let mut child_outputs: Vec<PhysicalPropertySet> =
                    Vec::with_capacity(expr.children.len());
                let mut child_cost_estimate = CostEstimate::default();
                let mut feasible = true;
                for (i, &cg) in expr.children.iter().enumerate() {
                    work.step()?;
                    let child_cost = self.optimize_group(memo, cg, &child_reqs[i])?;
                    if child_cost.is_infinite() {
                        feasible = false;
                        break;
                    }
                    let cw = self
                        .winners
                        .get(&(cg, child_reqs[i].clone()))
                        .expect("child just optimized; winner must be in cache");
                    child_cost_estimate = child_cost_estimate.add_sanitized(&cw.cost_estimate);
                    child_outputs.push(cw.output.clone());
                }
                if !feasible {
                    continue;
                }

                let partition_keys = match (&expr.op, &alt.kind) {
                    (
                        super::operator::Operator::PhysicalHashJoin(join),
                        PropertyAlternativeKind::ShuffleJoin,
                    ) => partition_key_bindings(
                        &memo.scalars,
                        join.condition.keys(),
                        &child_reqs,
                        &child_outputs,
                        work,
                    )?,
                    _ => Box::default(),
                };
                let mut child_output_refs = Vec::with_capacity(child_outputs.len());
                for output in &child_outputs {
                    work.step()?;
                    child_output_refs.push(output);
                }
                let provided = super::derive::derive_output_for_alternative(
                    &expr.op,
                    &memo.scalars,
                    &child_output_refs,
                    &alt.kind,
                    &own_stats.row_layout,
                    &partition_keys,
                );

                let cost_input = CostInput {
                    op: &expr.op,
                    own_stats: &own_stats,
                    child_stats: &child_stats_refs,
                    alt_kind: &alt.kind,
                    scalars: Some(&memo.scalars),
                    stats_input: Some(&self.stats_input),
                    options: &self.cost_options,
                };
                let operator_estimate = compute_cost_estimate(&cost_input).sanitized();
                let operator_cumulative_cost =
                    child_cost_estimate.add_sanitized(&operator_estimate);
                let mut candidate_estimate = operator_cumulative_cost.clone();
                // Bridge provided → required via enforcer if needed.
                let (actual_output, enforcer_info, candidate_materialized_enforcer_estimate) =
                    if provided.satisfies_in_group(required, group.logical_props.as_ref()) {
                        (provided, None, None)
                    } else {
                        let enforcers = super::derive::needed_enforcers(required, &provided);
                        if enforcers.is_empty() {
                            continue;
                        }
                        let group_stats = stats_for_group(
                            &memo.groups[group_id],
                            memo,
                            &self.stats_input,
                            self.control,
                        )?;
                        let mut candidate_materialized_enforcer_estimate: Option<CostEstimate> =
                            None;
                        for enforcer in &enforcers {
                            work.step()?;
                            let enforcer_estimate = super::derive::estimate_enforcer_cost_estimate(
                                enforcer,
                                &group_stats,
                                &self.cost_options,
                            )
                            .sanitized();
                            if candidate_materialized_enforcer_estimate.is_none() {
                                candidate_materialized_enforcer_estimate =
                                    Some(enforcer_estimate.clone());
                            }
                            candidate_estimate =
                                candidate_estimate.add_sanitized(&enforcer_estimate);
                        }
                        let kind = enforcers.into_iter().next().unwrap();
                        // Search cost includes every conceptual enforcer, but
                        // extract.rs currently materializes only this first one.
                        // The frozen explain self-cost must describe the exported
                        // enforcer node rather than the full conceptual chain.
                        let mut output = required.clone();
                        if matches!(kind, EnforcerKind::Sort(_)) {
                            output.distribution = provided.distribution.clone();
                        }
                        (
                            output,
                            Some(EnforcerInfo {
                                kind,
                                child_props: provided,
                            }),
                            candidate_materialized_enforcer_estimate,
                        )
                    };
                let candidate_cost = candidate_estimate.total_with_options(&self.cost_options);

                if candidate_cost < best_cost {
                    best_cost = candidate_cost;
                    best_cost_estimate = candidate_estimate;
                    best_operator_cost_estimate = operator_estimate.clone();
                    best_operator_cumulative_cost = operator_cumulative_cost;
                    best_enforcer_cost_estimate = candidate_materialized_enforcer_estimate;
                    best_operator_broadcast_decision = operator_broadcast_decision;
                    best_index = expr_idx;
                    best_enforcer = enforcer_info;
                    best_output = actual_output;
                    best_alt_kind = alt.kind;
                    best_child_props = child_reqs;
                    best_child_outputs = child_outputs;
                    best_partition_keys = partition_keys;
                }
            }
        }

        // Build a candidate even if its cost is INFINITY. The caller observes
        // final control before publishing either feasible or infeasible facts.
        let winner = if best_cost.is_infinite() {
            Winner::infeasible(group_id)
        } else {
            Winner::new(
                group_id,
                best_index,
                best_cost_estimate,
                best_operator_cost_estimate,
                best_operator_cumulative_cost,
                best_enforcer_cost_estimate,
                best_operator_broadcast_decision,
                &self.cost_options,
                best_enforcer,
                best_output,
                best_alt_kind,
                best_child_props,
                best_child_outputs,
                best_partition_keys,
            )
        };
        Ok(winner)
    }
}

#[cfg(test)]
pub(crate) fn cost_estimate_for_total(
    total_cost: TotalCost,
    cost_options: &CostOptions,
) -> CostEstimate {
    debug_assert!(total_cost.is_finite());
    let requested_total = if total_cost.is_finite() && total_cost > 0.0 {
        total_cost
    } else {
        0.0
    };
    if requested_total == 0.0 {
        return CostEstimate::default();
    }

    let mut closest_estimate: Option<(CostEstimate, f64)> = None;
    // Prefer a weight >= 1.0 so the synthetic dimension stays at or below the
    // scalar total and does not trip the per-dimension sanitizer cap.
    for require_weight_at_least_one in [true, false] {
        for (dimension_index, weight) in [
            cost_options.cpu_weight,
            cost_options.memory_weight,
            cost_options.network_weight,
        ]
        .into_iter()
        .enumerate()
        {
            if !weight.is_finite() || weight <= 0.0 || (require_weight_at_least_one && weight < 1.0)
            {
                continue;
            }

            let dimension_cost = requested_total / weight;
            if !dimension_cost.is_finite() || !(0.0..=MAX_FINITE_COST).contains(&dimension_cost) {
                continue;
            }

            let estimate = match dimension_index {
                0 => CostEstimate {
                    cpu_cost: dimension_cost,
                    memory_cost: 0.0,
                    network_cost: 0.0,
                    ..Default::default()
                },
                1 => CostEstimate {
                    cpu_cost: 0.0,
                    memory_cost: dimension_cost,
                    network_cost: 0.0,
                    ..Default::default()
                },
                2 => CostEstimate {
                    cpu_cost: 0.0,
                    memory_cost: 0.0,
                    network_cost: dimension_cost,
                    ..Default::default()
                },
                _ => unreachable!("fixed cost dimension list has three entries"),
            };

            let weighted_total = estimate.total_with_options(cost_options);
            let delta = (weighted_total - requested_total).abs();
            let tolerance = requested_total.abs().max(1.0) * 1.0e-12;
            if delta <= tolerance {
                return estimate;
            }
            match &closest_estimate {
                Some((_, closest_delta)) if *closest_delta <= delta => {}
                _ => closest_estimate = Some((estimate, delta)),
            }
        }
    }

    closest_estimate
        .map(|(estimate, _)| estimate)
        .unwrap_or_else(|| CostEstimate {
            cpu_cost: MAX_FINITE_COST,
            memory_cost: 0.0,
            network_cost: 0.0,
            ..Default::default()
        })
}

// ---------------------------------------------------------------------------
// Statistics helper
// ---------------------------------------------------------------------------

/// Get a group's collapsed statistic: the lexicographic-argmax representative's
/// stats cached in `logical_props` (set by `derive_group_statistics`). If those
/// are absent (defensive — should not happen post-derive), re-pick via
/// `pick_group_representative`, the same collapse helper the derive path uses.
fn stats_for_group(
    group: &super::memo::Group,
    memo: &Memo,
    stats_input: &OptimizerStatsInput,
    control: &dyn PureCompileControl,
) -> Result<crate::optimizer::statistics::Statistics, SqlCompileError> {
    control.checkpoint(CompilePhase::Validate, 0)?;
    // Try logical props first (set by derive_group_statistics). Once Site 1
    // (derive_group_statistics_for) is argmax-correct, this cache already holds
    // the lexicographic-argmax representative's stats.
    if let Some(ref lp) = group.logical_props {
        let result = lp.statistics();
        control.checkpoint(CompilePhase::Validate, 0)?;
        return Ok(result);
    }

    // Defensive fallback (should not happen in practice — logical_props is
    // populated by derive_group_statistics): re-pick the representative via the
    // same shared argmax helper Site 1 uses, so this path stays consistent
    // rather than re-deriving from first().
    let result =
        crate::optimizer::stats::pick_group_representative(memo, group.id, stats_input, control)?
            .map(|(_, stats)| stats)
            .unwrap_or_else(|| {
                // Empty group — should not happen in practice.
                crate::optimizer::statistics::Statistics {
                    output_row_count: 1.0,
                    row_count_confidence: crate::optimizer::statistics::Confidence::Fallback,
                    column_statistics: HashMap::new(),
                    ..Default::default()
                }
            });
    control.checkpoint(CompilePhase::Validate, 0)?;
    Ok(result)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests;
