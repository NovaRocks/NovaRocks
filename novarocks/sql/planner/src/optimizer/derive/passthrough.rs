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

//! Passthrough operators — operators with a single child whose output mirrors
//! the child's output. Two flavours:
//!
//! 1. **Distribution-blind** (Filter / Project / CTEProduce): these operators
//!    do not constrain their child's distribution.
//!    Their `derive_required` therefore returns `Any` for the child slot,
//!    letting the optimizer freely choose the cheapest distribution for the
//!    subtree below. Any mismatch with the parent's required distribution is
//!    handled by an enforcer placed **above** the passthrough — preserving
//!    distributed execution of the passthrough's computation (StarRocks
//!    canonical: `Gather → Project → Scan` rather than `Project → Gather →
//!    Scan`).
//!
//! 2. **Global barrier** (Limit): a global `LIMIT 10` must produce one query-wide
//!    row stream, not one stream per worker. It therefore requires a Gather child
//!    and reports Gather output even when the parent requirement is Any.
//!
//! 3. **Full-passthrough** (TableFunction): the parent's required distribution
//!    is propagated to the child. TableFunction's semantics are operator-specific
//!    and not generally distribution-blind; we keep the safe pass-through here.
//!
//! Filter and the non-project operators below preserve the child's output.
//! Project remaps only properties backed by identity projections.

use crate::optimizer::property::OrderingSpec;
use crate::optimizer::property::{DistributionSpec, PhysicalPropertySet};
use crate::optimizer::scalar::ScalarArena;
use crate::optimizer::scalar_expr::column_id;

/// Output of a passthrough operator equals its single child's output.
pub(crate) fn passthrough_output(children_outputs: &[&PhysicalPropertySet]) -> PhysicalPropertySet {
    children_outputs
        .first()
        .copied()
        .cloned()
        .unwrap_or_else(PhysicalPropertySet::any)
}

/// Required input of a **distribution-blind** passthrough operator: returns
/// `[Any]` so the child is free to pick the cheapest distribution. Any
/// mismatch with the parent's required distribution is resolved by an
/// enforcer placed above the passthrough.
pub(crate) fn passthrough_required_distribution_blind(
    _parent_required: &PhysicalPropertySet,
) -> Vec<PhysicalPropertySet> {
    vec![PhysicalPropertySet::any()]
}

/// Required input of a **full-passthrough** operator: forwards the parent's
/// required distribution and ordering verbatim. Use for operators whose
/// correctness depends on the child satisfying the parent's distribution
/// before they fire (e.g. global `LIMIT` requires Gather).
pub(crate) fn passthrough_required_full(
    parent_required: &PhysicalPropertySet,
) -> Vec<PhysicalPropertySet> {
    vec![parent_required.clone()]
}

use crate::optimizer::operator::{
    CTEProduceOp, ChangeEventExpandOp, FilterOp, LimitOp, ProjectOp, RepeatOp, TableFunctionOp,
};

use super::{DeriveOutput, DeriveRequired};

/// Distribution-blind passthroughs: `derive_required` returns `[Any]`.
macro_rules! passthrough_distribution_blind_impls {
    ($($op:ty),+ $(,)?) => {
        $(
            impl DeriveOutput for $op {
                fn derive_output(
                    &self,
                    _scalars: &ScalarArena,
                    children: &[&PhysicalPropertySet],
                ) -> PhysicalPropertySet {
                    passthrough_output(children)
                }
            }

            impl DeriveRequired for $op {
                fn derive_required(
                    &self,
                    _scalars: &ScalarArena,
                    parent_required: &PhysicalPropertySet,
                    _n: usize,
                ) -> Vec<PhysicalPropertySet> {
                    passthrough_required_distribution_blind(parent_required)
                }
            }
        )+
    };
}

passthrough_distribution_blind_impls!(FilterOp, CTEProduceOp,);

impl DeriveOutput for ProjectOp {
    fn derive_output(
        &self,
        scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        let Some(child) = children.first() else {
            return PhysicalPropertySet::any();
        };
        let map_column = |source| {
            self.items
                .iter()
                .filter(|item| column_id(scalars, item.expr) == Some(source))
                .min_by_key(|item| (item.output_column_id != source, item.output_column_id))
                .map(|item| item.output_column_id)
        };
        let distribution = match &child.distribution {
            DistributionSpec::HashPartitioned { cols, source } => cols
                .iter()
                .copied()
                .map(map_column)
                .collect::<Option<Vec<_>>>()
                .map_or(DistributionSpec::Any, |cols| {
                    DistributionSpec::HashPartitioned {
                        cols,
                        source: *source,
                    }
                }),
            DistributionSpec::Broadcast
                if self.items.iter().any(|item| {
                    !scalars
                        .effects(item.expr)
                        .expression
                        .value_stability
                        .is_replica_deterministic()
                }) =>
            {
                DistributionSpec::Any
            }
            distribution => distribution.clone(),
        };
        let ordering = match &child.ordering {
            OrderingSpec::Any => OrderingSpec::Any,
            OrderingSpec::Required(keys) => {
                OrderingSpec::from_sort_keys(keys.iter().map_while(|key| {
                    map_column(key.column).map(|column| crate::optimizer::property::SortKey {
                        column,
                        asc: key.asc,
                        nulls_first: key.nulls_first,
                    })
                }))
            }
        };
        PhysicalPropertySet {
            distribution,
            ordering,
        }
    }
}

impl DeriveRequired for ProjectOp {
    fn derive_required(
        &self,
        _scalars: &ScalarArena,
        parent_required: &PhysicalPropertySet,
        _n: usize,
    ) -> Vec<PhysicalPropertySet> {
        passthrough_required_distribution_blind(parent_required)
    }
}

impl DeriveOutput for RepeatOp {
    fn derive_output(
        &self,
        _scalars: &ScalarArena,
        _children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        // Repeat rewrites grouping-set keys by NULLing inactive rollup columns
        // and appending grouping-id slots. Any child hash partitioning on the
        // original keys is no longer valid for the repeated rows; a parent
        // aggregate must add a fresh exchange on the post-repeat keys.
        PhysicalPropertySet::any()
    }
}

impl DeriveRequired for RepeatOp {
    fn derive_required(
        &self,
        _scalars: &ScalarArena,
        _parent_required: &PhysicalPropertySet,
        _n: usize,
    ) -> Vec<PhysicalPropertySet> {
        vec![PhysicalPropertySet::any()]
    }
}

impl DeriveOutput for ChangeEventExpandOp {
    fn derive_output(
        &self,
        _scalars: &ScalarArena,
        _children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        PhysicalPropertySet::any()
    }
}

impl DeriveRequired for ChangeEventExpandOp {
    fn derive_required(
        &self,
        _scalars: &ScalarArena,
        _parent_required: &PhysicalPropertySet,
        _n: usize,
    ) -> Vec<PhysicalPropertySet> {
        vec![PhysicalPropertySet::any()]
    }
}

/// Full-passthrough operators: `derive_required` forwards `parent_required`.
macro_rules! passthrough_full_impls {
    ($($op:ty),+ $(,)?) => {
        $(
            impl DeriveOutput for $op {
                fn derive_output(
                    &self,
                    _scalars: &ScalarArena,
                    children: &[&PhysicalPropertySet],
                ) -> PhysicalPropertySet {
                    passthrough_output(children)
                }
            }

            impl DeriveRequired for $op {
                fn derive_required(
                    &self,
                    _scalars: &ScalarArena,
                    parent_required: &PhysicalPropertySet,
                    _n: usize,
                ) -> Vec<PhysicalPropertySet> {
                    passthrough_required_full(parent_required)
                }
            }
        )+
    };
}

impl DeriveOutput for LimitOp {
    fn derive_output(
        &self,
        _scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        PhysicalPropertySet {
            distribution: DistributionSpec::Gather,
            ordering: children
                .first()
                .map(|child| child.ordering.clone())
                .unwrap_or(OrderingSpec::Any),
        }
    }
}

impl DeriveRequired for LimitOp {
    fn derive_required(
        &self,
        _scalars: &ScalarArena,
        parent_required: &PhysicalPropertySet,
        _n: usize,
    ) -> Vec<PhysicalPropertySet> {
        vec![PhysicalPropertySet {
            distribution: DistributionSpec::Gather,
            ordering: parent_required.ordering.clone(),
        }]
    }
}

passthrough_full_impls!(TableFunctionOp);

#[cfg(test)]
mod tests;
