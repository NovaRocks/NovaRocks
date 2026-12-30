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

//! Per-operator physical-property deriver traits and dispatchers.
//!
//! Top-down Cascades search consults these visitors to:
//!   1. derive_required: what each child group must satisfy (top-down,
//!      before children are optimized — no child visibility).
//!   2. derive_output: what this physical expression actually delivers,
//!      given the children's chosen-winner outputs (after children are
//!      optimized).
//!
//! The asymmetry between (1) and (2) is structural — see the G3 spec
//! `docs/design/specs/2026-05-21-g3-output-properties-visitor-design.md`
//! §1 for the explanation.

use super::cost::{CostOptions, estimate_distribution_cost_estimate, estimate_sort_cost_estimate};
use super::memo::TotalCost;
use super::operator::*;
use super::property::*;
use super::scalar::{ScalarArena, ScalarId, ScalarNode, SortKey as ScalarSortKey};
use super::statistics::{CostEstimate, Statistics};
use crate::column_id::ColumnId;

// ---------------------------------------------------------------------------
// Trait contracts
// ---------------------------------------------------------------------------

pub(crate) trait DeriveOutput {
    /// Compute the physical-property set this operator's chosen physical
    /// expression actually delivers, given the children's chosen-winner
    /// outputs (in child-slot order).
    fn derive_output(
        &self,
        scalars: &ScalarArena,
        children_outputs: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet;
}

pub(crate) trait DeriveRequired {
    /// Compute the required physical-property set for each child slot.
    ///
    /// Top-down: children outputs are NOT yet known when this is called.
    fn derive_required(
        &self,
        scalars: &ScalarArena,
        parent_required: &PhysicalPropertySet,
        num_children: usize,
    ) -> Vec<PhysicalPropertySet>;
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) enum PropertyAlternativeKind {
    Default,
    BroadcastJoin,
    ShuffleJoin,
    SingletonJoin,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) struct ChildRequirementAlternative {
    pub kind: PropertyAlternativeKind,
    pub child_props: Vec<PhysicalPropertySet>,
}

impl ChildRequirementAlternative {
    pub(crate) fn default(child_props: Vec<PhysicalPropertySet>) -> Self {
        Self {
            kind: PropertyAlternativeKind::Default,
            child_props,
        }
    }
}

pub(super) fn scalar_expr_to_column_id(scalars: &ScalarArena, expr: ScalarId) -> Option<ColumnId> {
    match scalars.node(expr) {
        ScalarNode::ColumnRef(column_id) if *column_id != ColumnId::UNSET => Some(*column_id),
        _ => None,
    }
}

pub(super) fn scalar_exprs_to_column_ids(
    scalars: &ScalarArena,
    exprs: &[ScalarId],
) -> Option<Vec<ColumnId>> {
    let mut out = Vec::with_capacity(exprs.len());
    for expr in exprs {
        out.push(scalar_expr_to_column_id(scalars, *expr)?);
    }
    Some(out)
}

/// The logical planner projects every order key below its consumer. A key that
/// is still an expression here has no column to carry it across an exchange.
pub(crate) fn check_order_columns<'a>(
    scalars: &ScalarArena,
    keys: impl IntoIterator<Item = &'a ScalarId>,
) -> Result<(), String> {
    match keys
        .into_iter()
        .find(|&&key| scalar_expr_to_column_id(scalars, key).is_none())
    {
        None => Ok(()),
        Some(&key) => Err(format!(
            "order key {:?} is not an input column",
            scalars.node(key)
        )),
    }
}

/// The implementation rules reject a key that is not an input column.
pub(super) fn ordering_from_scalar_sort_keys(
    scalars: &ScalarArena,
    sort_keys: &[ScalarSortKey],
) -> OrderingSpec {
    OrderingSpec::from_sort_keys(sort_keys.iter().map(|key| {
        SortKey {
            column: scalar_expr_to_column_id(scalars, key.expr)
                .expect("a physical order key is an input column"),
            asc: key.asc,
            nulls_first: key.nulls_first,
        }
    }))
}

/// One ordered stream that also keeps equal partition keys together. Without
/// an effective partition key this is a requirement on the whole input.
pub(super) fn partition_then_order(
    scalars: &ScalarArena,
    partition_by: &[ScalarId],
    order_by: &[ScalarSortKey],
    shared: &[SortKey],
) -> OrderingSpec {
    let partition = partition_by.iter().map(|&expr| ScalarSortKey {
        expr,
        asc: true,
        nulls_first: true,
        display: None,
    });
    let own: Vec<_> = partition.chain(order_by.iter().cloned()).collect();
    let own = match ordering_from_scalar_sort_keys(scalars, &own) {
        OrderingSpec::Any => Vec::new(),
        OrderingSpec::Required(keys) => keys,
    };
    OrderingSpec::from_sort_keys(own.into_iter().chain(shared.iter().cloned()))
}

// ---------------------------------------------------------------------------
// Dispatchers
// ---------------------------------------------------------------------------

/// Dispatch `derive_output` based on the operator's concrete variant.
pub(crate) fn derive_output(
    op: &Operator,
    scalars: &ScalarArena,
    children_outputs: &[&PhysicalPropertySet],
) -> PhysicalPropertySet {
    match op {
        Operator::PhysicalScan(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalValues(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalSystemTable(_) => PhysicalPropertySet::any(),
        Operator::PhysicalGenerateSeries(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalCTEConsume(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalUnion(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalIntersect(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalExcept(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalCTEAnchor(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalDistribution(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalFilter(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalProject(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalLimit(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalAssertOneRow(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalCTEProduce(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalRepeat(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalChangeEventExpand(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalContentApply(_) => PhysicalPropertySet::any(),
        Operator::PhysicalPersistentGroupingHash(_) => children_outputs
            .first()
            .copied()
            .cloned()
            .unwrap_or_else(PhysicalPropertySet::any),
        Operator::PhysicalTableFunction(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalWindow(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalRowPattern(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalNestLoopJoin(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalHashAggregate(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalSort(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalTopN(o) => o.derive_output(scalars, children_outputs),
        Operator::PhysicalHashJoin(o) => o.derive_output(scalars, children_outputs),
        op => {
            debug_assert!(
                !op.is_physical(),
                "missing dispatch arm for physical operator: {op:?}"
            );
            unreachable!("derive_output called on logical operator: {op:?}");
        }
    }
}

pub(crate) fn derive_output_for_alternative(
    op: &Operator,
    scalars: &ScalarArena,
    children_outputs: &[&PhysicalPropertySet],
    alt_kind: &PropertyAlternativeKind,
    visible: &[ColumnId],
    bindings: &[hash_join::PartitionKeyBinding],
) -> PhysicalPropertySet {
    match op {
        Operator::PhysicalHashJoin(o) => {
            o.derive_output_for_alternative(scalars, children_outputs, alt_kind, visible, bindings)
        }
        _ => derive_output(op, scalars, children_outputs),
    }
}

/// Dispatch `derive_required` based on the operator's concrete variant.
pub(crate) fn derive_required(
    op: &Operator,
    scalars: &ScalarArena,
    parent_required: &PhysicalPropertySet,
    num_children: usize,
) -> Vec<PhysicalPropertySet> {
    match op {
        Operator::PhysicalScan(o) => o.derive_required(scalars, parent_required, num_children),
        Operator::PhysicalValues(o) => o.derive_required(scalars, parent_required, num_children),
        Operator::PhysicalSystemTable(_) => vec![],
        Operator::PhysicalGenerateSeries(o) => {
            o.derive_required(scalars, parent_required, num_children)
        }
        Operator::PhysicalCTEConsume(o) => {
            o.derive_required(scalars, parent_required, num_children)
        }
        Operator::PhysicalUnion(o) => o.derive_required(scalars, parent_required, num_children),
        Operator::PhysicalIntersect(o) => o.derive_required(scalars, parent_required, num_children),
        Operator::PhysicalExcept(o) => o.derive_required(scalars, parent_required, num_children),
        Operator::PhysicalCTEAnchor(o) => o.derive_required(scalars, parent_required, num_children),
        Operator::PhysicalDistribution(o) => {
            o.derive_required(scalars, parent_required, num_children)
        }
        Operator::PhysicalFilter(o) => o.derive_required(scalars, parent_required, num_children),
        Operator::PhysicalProject(o) => o.derive_required(scalars, parent_required, num_children),
        Operator::PhysicalLimit(o) => o.derive_required(scalars, parent_required, num_children),
        Operator::PhysicalAssertOneRow(o) => {
            o.derive_required(scalars, parent_required, num_children)
        }
        Operator::PhysicalCTEProduce(o) => {
            o.derive_required(scalars, parent_required, num_children)
        }
        Operator::PhysicalRepeat(o) => o.derive_required(scalars, parent_required, num_children),
        // Exact paired exchanges are authored together by contract lowering.
        Operator::PhysicalContentApply(_) => vec![PhysicalPropertySet::any(); num_children],
        Operator::PhysicalPersistentGroupingHash(_) => {
            vec![PhysicalPropertySet::any(); num_children]
        }
        Operator::PhysicalChangeEventExpand(o) => {
            o.derive_required(scalars, parent_required, num_children)
        }
        Operator::PhysicalTableFunction(o) => {
            o.derive_required(scalars, parent_required, num_children)
        }
        Operator::PhysicalWindow(o) => o.derive_required(scalars, parent_required, num_children),
        Operator::PhysicalRowPattern(o) => {
            o.derive_required(scalars, parent_required, num_children)
        }
        Operator::PhysicalNestLoopJoin(o) => {
            o.derive_required(scalars, parent_required, num_children)
        }
        Operator::PhysicalHashAggregate(o) => {
            o.derive_required(scalars, parent_required, num_children)
        }
        Operator::PhysicalSort(o) => o.derive_required(scalars, parent_required, num_children),
        Operator::PhysicalTopN(o) => o.derive_required(scalars, parent_required, num_children),
        Operator::PhysicalHashJoin(o) => o.derive_required(scalars, parent_required, num_children),
        op => {
            debug_assert!(
                !op.is_physical(),
                "missing dispatch arm for physical operator: {op:?}"
            );
            unreachable!("derive_required called on logical operator: {op:?}");
        }
    }
}

pub(crate) fn derive_required_alternatives(
    op: &Operator,
    scalars: &ScalarArena,
    parent_required: &PhysicalPropertySet,
    num_children: usize,
) -> Vec<ChildRequirementAlternative> {
    match op {
        Operator::PhysicalHashJoin(o) => {
            o.derive_required_alternatives(scalars, parent_required, num_children)
        }

        _ => vec![ChildRequirementAlternative::default(derive_required(
            op,
            scalars,
            parent_required,
            num_children,
        ))],
    }
}

// ---------------------------------------------------------------------------
// Enforcer helpers — single source of truth (search.rs re-exports EnforcerKind).
// ---------------------------------------------------------------------------

/// Determine what enforcers are needed to bridge `provided` → `required`.
///
/// A sort for one global order reads any single-copy input. With
/// `distributed_sort` every producer sorts its own rows and an ordered gather
/// merges them, so the rows are not collected first. Otherwise a separate
/// gather precedes the sort.
pub(crate) fn needed_enforcers(
    required: &PhysicalPropertySet,
    provided: &PhysicalPropertySet,
    group: Option<&super::memo::LogicalProperties>,
    distributed_sort: bool,
) -> Vec<EnforcerKind> {
    let mut enforcers = Vec::new();
    if provided.satisfies(required) {
        return enforcers;
    }
    if distributed_sort
        && required.distribution == DistributionSpec::Gather
        && required.ordering != OrderingSpec::Any
        && provided.distribution != DistributionSpec::Broadcast
    {
        return vec![EnforcerKind::Sort(required.ordering.clone())];
    }
    if !provided.distribution_satisfies_in_group(required, group) {
        let exchange = match &required.distribution {
            DistributionSpec::Window(keys) => DistributionSpec::shuffle_agg(keys.iter().copied()),
            spec => spec.clone(),
        };
        enforcers.push(EnforcerKind::Distribution(exchange));
    }
    let exchanged;
    let input = if let Some(step) = enforcers.first() {
        exchanged = enforcer_output(step, provided);
        &exchanged
    } else {
        provided
    };
    if !input.ordering.satisfies(&required.ordering) {
        enforcers.push(EnforcerKind::Sort(required.ordering.clone()));
    }
    enforcers
}

pub(crate) fn enforcer_output(
    kind: &EnforcerKind,
    input: &PhysicalPropertySet,
) -> PhysicalPropertySet {
    match kind {
        EnforcerKind::Distribution(spec) => enforcer::exchange_output(spec),
        // Like a sort in the query, this one produces one global stream.
        EnforcerKind::Sort(ordering) => PhysicalPropertySet {
            distribution: DistributionSpec::Gather,
            ordering: ordering.clone(),
        },
    }
}

/// Estimate the dimensional cost of an enforcer given group statistics and the
/// distribution it reads.
pub(crate) fn estimate_enforcer_cost_estimate(
    enforcer: &EnforcerKind,
    input: &DistributionSpec,
    stats: &Statistics,
    options: &CostOptions,
) -> CostEstimate {
    match enforcer {
        EnforcerKind::Distribution(target) => {
            estimate_distribution_cost_estimate(target, stats, options)
        }
        EnforcerKind::Sort(_) => global_sort_cost_estimate(
            estimate_sort_cost_estimate(stats, options),
            input,
            stats,
            options,
        ),
    }
}

/// A global sort carries its rows to one instance unless they are there.
pub(crate) fn global_sort_cost_estimate(
    sort: CostEstimate,
    input: &DistributionSpec,
    stats: &Statistics,
    options: &CostOptions,
) -> CostEstimate {
    if *input == DistributionSpec::Gather {
        return sort;
    }
    sort.add_sanitized(&estimate_distribution_cost_estimate(
        &DistributionSpec::Gather,
        stats,
        options,
    ))
}

/// Estimate the cost of an enforcer given group statistics.
#[allow(
    dead_code,
    reason = "Retained for staged SQL planner migration consumers and test helpers."
)]
pub(crate) fn estimate_enforcer_cost(enforcer: &EnforcerKind, stats: &Statistics) -> TotalCost {
    let options = CostOptions::default();
    estimate_enforcer_cost_estimate(enforcer, &DistributionSpec::Gather, stats, &options)
        .total_with_options(&options)
}

// ---------------------------------------------------------------------------
// EnforcerKind type — single source of truth, re-exported from search.rs.
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub(crate) enum EnforcerKind {
    Distribution(DistributionSpec),
    Sort(OrderingSpec),
}

#[cfg(test)]
mod tests;

// ---------------------------------------------------------------------------
// Sub-modules — populated by Tasks 3–13
// ---------------------------------------------------------------------------

pub(crate) mod assert_one_row;
pub(crate) mod cte;
pub(crate) mod enforcer;
pub(crate) mod hash_aggregate;
pub(crate) mod hash_join;
pub(crate) mod nest_loop_join;
pub(crate) mod passthrough;
mod row_pattern;
pub(crate) mod scan;
pub(crate) mod set_op;
pub(crate) mod sort;
pub(crate) mod top_n;
pub(crate) mod window;
