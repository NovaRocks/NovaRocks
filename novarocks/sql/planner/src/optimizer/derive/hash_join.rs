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

//! HashJoin: Shuffle / Broadcast / Colocate.

use crate::column_id::ColumnId;
use crate::optimizer::operator::{
    JoinDistribution, PhysicalHashJoinEqCondition, PhysicalHashJoinOp,
};
use crate::optimizer::property::{DistributionSpec, HashSource, OrderingSpec, PhysicalPropertySet};
use crate::optimizer::scalar::ScalarArena;
use arrow::datatypes::DataType;

use super::{
    ChildRequirementAlternative, DeriveOutput, DeriveRequired, PropertyAlternativeKind,
    scalar_expr_to_column_id,
};

pub(crate) fn join_execution_distribution_for_alternative(
    alt_kind: &PropertyAlternativeKind,
) -> Option<crate::optimizer::optimized_tree::JoinExecutionDistribution> {
    match alt_kind {
        PropertyAlternativeKind::BroadcastJoin => {
            Some(crate::optimizer::optimized_tree::JoinExecutionDistribution::Broadcast)
        }
        PropertyAlternativeKind::ShuffleJoin => {
            Some(crate::optimizer::optimized_tree::JoinExecutionDistribution::Partitioned)
        }
        PropertyAlternativeKind::SingletonJoin => {
            Some(crate::optimizer::optimized_tree::JoinExecutionDistribution::Singleton)
        }
        PropertyAlternativeKind::Default => None,
    }
}

/// Join types whose output rows are streamed from the left side intact —
/// the join only filters/augments by attaching right-side data on a per-
/// row basis. For these, output distribution follows the left child.
///
/// For RightOuter / RightSemi / RightAnti / FullOuter the output is NOT
/// preserved-left (see hash_join.rs derive_output's else branch).
fn preserves_left(jk: &crate::common::JoinKind) -> bool {
    use crate::common::JoinKind::*;
    matches!(
        jk,
        Inner | LeftOuter | LeftSemi | LeftAnti | LeftMark { .. } | Cross
    )
}

fn shuffle_source(arena: &ScalarArena, keys: &[PhysicalHashJoinEqCondition]) -> HashSource {
    if keys.iter().any(|key| {
        novarocks_scalar_types::contains_variant(arena.value_type(key.left).value_type())
    }) {
        HashSource::VariantJoin
    } else {
        HashSource::ShuffleJoin
    }
}

fn shuffle_join_column_ids(
    arena: &ScalarArena,
    eq_conditions: &[PhysicalHashJoinEqCondition],
) -> Vec<ColumnId> {
    let mut cols = Vec::new();
    for eq in eq_conditions {
        let (Some(left_col), Some(right_col)) = (
            scalar_expr_to_column_id(arena, eq.left),
            scalar_expr_to_column_id(arena, eq.right),
        ) else {
            continue;
        };
        cols.push(left_col);
        cols.push(right_col);
    }
    cols
}

fn shuffle_join_side_column_ids(
    arena: &ScalarArena,
    eq_conditions: &[PhysicalHashJoinEqCondition],
) -> (Vec<ColumnId>, Vec<ColumnId>) {
    let mut left = Vec::new();
    let mut right = Vec::new();
    for eq in eq_conditions {
        let (Some(left_col), Some(right_col)) = (
            scalar_expr_to_column_id(arena, eq.left),
            scalar_expr_to_column_id(arena, eq.right),
        ) else {
            continue;
        };
        left.push(left_col);
        right.push(right_col);
    }
    (left, right)
}

fn hash_partition_types_are_compatible(left: &DataType, right: &DataType) -> bool {
    left == right
}

pub(in crate::optimizer) fn shuffle_join_eq_condition_is_supported(
    arena: &ScalarArena,
    eq: &PhysicalHashJoinEqCondition,
) -> bool {
    scalar_expr_to_column_id(arena, eq.left).is_some()
        && scalar_expr_to_column_id(arena, eq.right).is_some()
        && [eq.left, eq.right].into_iter().all(|operand| {
            eq.match_relation
                .supports_typed(arena.value_type(operand), eq.null_safe)
        })
        && hash_partition_types_are_compatible(arena.data_type(eq.left), arena.data_type(eq.right))
        && {
            let left = arena.value_type(eq.left);
            let right = arena.value_type(eq.right);
            let variant = novarocks_scalar_types::contains_variant(left.value_type())
                || novarocks_scalar_types::contains_variant(right.value_type());
            !variant
                || (left.value_type().kind() == right.value_type().kind()
                    && novarocks_scalar_types::PartitionHashAlgorithm::VariantV1
                        .supports_partition_value_type(left))
        }
}

fn shuffle_join_keys_are_supported(
    arena: &ScalarArena,
    eq_conditions: &[PhysicalHashJoinEqCondition],
) -> bool {
    !eq_conditions.is_empty()
        && eq_conditions
            .iter()
            .all(|eq| shuffle_join_eq_condition_is_supported(arena, eq))
}

fn has_duplicates(cols: &[ColumnId]) -> bool {
    let mut seen = std::collections::HashSet::new();
    cols.iter().any(|col| !seen.insert(*col))
}

fn same_key_set(parent_cols: &[ColumnId], keys: &[ColumnId]) -> bool {
    parent_cols.len() == keys.len()
        && !has_duplicates(parent_cols)
        && !has_duplicates(keys)
        && parent_cols.iter().all(|col| keys.contains(col))
}

fn aligned_shuffle_keys(
    arena: &ScalarArena,
    eq_conditions: &[PhysicalHashJoinEqCondition],
    parent_required: &PhysicalPropertySet,
) -> (Vec<ColumnId>, Vec<ColumnId>) {
    if !shuffle_join_keys_are_supported(arena, eq_conditions) {
        return (Vec::new(), Vec::new());
    }

    let fallback = || shuffle_join_side_column_ids(arena, eq_conditions);
    // A projected key is private to this join. Keep the original comparison
    // order on both inputs, including repeated positions on the other side.
    if eq_conditions
        .iter()
        .any(|key| key.facts.has_private_columns())
    {
        return fallback();
    }

    let DistributionSpec::HashPartitioned {
        cols: parent_cols,
        source,
    } = &parent_required.distribution
    else {
        return fallback();
    };
    if *source != shuffle_source(arena, eq_conditions) {
        return fallback();
    }

    let mut left = Vec::with_capacity(eq_conditions.len());
    let mut right = Vec::with_capacity(eq_conditions.len());
    for eq in eq_conditions {
        let (Some(left_col), Some(right_col)) = (
            scalar_expr_to_column_id(arena, eq.left),
            scalar_expr_to_column_id(arena, eq.right),
        ) else {
            return fallback();
        };
        left.push(left_col);
        right.push(right_col);
    }

    let match_keys = if same_key_set(parent_cols, &left) {
        &left
    } else if same_key_set(parent_cols, &right) {
        &right
    } else {
        return fallback();
    };

    let mut aligned_left = Vec::with_capacity(parent_cols.len());
    let mut aligned_right = Vec::with_capacity(parent_cols.len());
    for parent_col in parent_cols {
        let Some(pos) = match_keys
            .iter()
            .position(|match_col| match_col == parent_col)
        else {
            return fallback();
        };
        aligned_left.push(left[pos]);
        aligned_right.push(right[pos]);
    }
    if has_duplicates(&aligned_left) || has_duplicates(&aligned_right) {
        return fallback();
    }
    (aligned_left, aligned_right)
}

fn hash_join_only_shuffle(join_type: crate::common::JoinKind) -> bool {
    use crate::common::JoinKind::*;
    matches!(join_type, RightOuter | RightSemi | RightAnti | FullOuter)
}

fn hash_join_only_broadcast(join_type: crate::common::JoinKind) -> bool {
    use crate::common::JoinKind::*;
    matches!(join_type, NullAwareLeftAnti | LeftMark { .. })
}

/// Given a set of column ids representing a HashPartitioned key, and the
/// join's `eq_conditions`, return the input extended with the
/// equivalence-class partner from each matching eq pair.
///
/// Rationale: after `JOIN ON L = R`, output rows satisfy `L == R`, so the
/// output can expose both ids as equivalent hash keys for downstream
/// source-aware distribution checks. G4 keeps the source on the enriched
/// distribution; it does not rely on the old global containAll rule.
fn expand_with_eq_equivalents(
    arena: &ScalarArena,
    cols: &[ColumnId],
    eq_conditions: &[PhysicalHashJoinEqCondition],
) -> Vec<ColumnId> {
    let mut out: Vec<ColumnId> = cols.to_vec();
    for eq in eq_conditions {
        if eq.facts.has_private_columns() {
            continue;
        }
        let (Some(lc), Some(rc)) = (
            scalar_expr_to_column_id(arena, eq.left),
            scalar_expr_to_column_id(arena, eq.right),
        ) else {
            continue;
        };
        if out.contains(&lc) && !out.contains(&rc) {
            out.push(rc);
        }
        if out.contains(&rc) && !out.contains(&lc) {
            out.push(lc);
        }
    }
    out
}

impl DeriveRequired for PhysicalHashJoinOp {
    fn derive_required(
        &self,
        scalars: &ScalarArena,
        _parent_required: &PhysicalPropertySet,
        _n: usize,
    ) -> Vec<PhysicalPropertySet> {
        match self.distribution {
            JoinDistribution::Unknown => {
                panic!("unknown join distribution should be resolved before property derivation")
            }
            JoinDistribution::Shuffle => {
                self.shuffle_required_alternative(scalars, _parent_required)
                    .child_props
            }
            JoinDistribution::Broadcast => {
                // Do NOT propagate the parent's HashPartitioned requirement
                // into the LEFT child. Pushing HashPart([X]) down can place
                // a Distribution enforcer over a child whose logical scope
                // does not contain X (after JoinCommutativity swaps children
                // or when the parent's required col is the RIGHT side of an
                // eq pair — `orient_eq_pair` cannot distinguish these when
                // both children share a column name like `c0`). Instead,
                // rely on `derive_output`'s eq-equivalent enrichment to let
                // the join's output satisfy the parent natively; if not,
                // the optimizer places a single Distribution enforcer ON
                // TOP of the join, where every column the parent named is
                // in scope.
                vec![PhysicalPropertySet::any(), PhysicalPropertySet::gather()]
            }
            JoinDistribution::Colocate => {
                vec![PhysicalPropertySet::any(), PhysicalPropertySet::any()]
            }
            JoinDistribution::Singleton => {
                vec![PhysicalPropertySet::gather(), PhysicalPropertySet::gather()]
            }
        }
    }
}

impl PhysicalHashJoinOp {
    fn visible_distribution(&self, distribution: DistributionSpec) -> DistributionSpec {
        if let DistributionSpec::HashPartitioned { cols, .. } = &distribution
            && self
                .condition
                .keys()
                .iter()
                .flat_map(|key| key.facts.private_columns())
                .any(|id| cols.contains(&id))
        {
            return DistributionSpec::Any;
        }
        distribution
    }

    fn preserve_left_output_distribution(
        &self,
        scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        let left = children
            .first()
            .copied()
            .cloned()
            .unwrap_or_else(PhysicalPropertySet::any);
        let distribution = match left.distribution {
            DistributionSpec::HashPartitioned {
                cols,
                source: HashSource::ShuffleAgg,
            } => DistributionSpec::hash_partitioned(
                if self.join_type == crate::common::JoinKind::Inner {
                    expand_with_eq_equivalents(scalars, &cols, self.condition.keys())
                } else {
                    // Outer NULL extension and semi/anti projection do not
                    // publish an equality between both input keys.
                    cols
                },
                HashSource::ShuffleAgg,
            ),
            DistributionSpec::HashPartitioned {
                source: HashSource::ShuffleJoin,
                ..
            } => DistributionSpec::Any,
            other => other,
        };
        PhysicalPropertySet {
            distribution: self.visible_distribution(distribution),
            ordering: OrderingSpec::Any,
        }
    }

    fn derive_shuffle_output(
        &self,
        scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        use crate::common::JoinKind::*;
        if self
            .condition
            .keys()
            .iter()
            .any(|key| key.match_relation == novarocks_scalar_types::JoinKeyMatch::JsonCanonical)
        {
            return PhysicalPropertySet::any();
        }
        // Only an inner join publishes equality between both output keys.
        // A preserved side keeps its chosen child's actual partition facts,
        // including the key order aligned for the parent's requirements.
        let preserved_side = match self.join_type {
            Inner
                if self
                    .condition
                    .keys()
                    .iter()
                    .any(|key| key.facts.has_private_columns()) =>
            {
                match self.build_side {
                    crate::optimizer::operator::HashJoinBuildSide::Right => 0,
                    crate::optimizer::operator::HashJoinBuildSide::Left => 1,
                }
            }
            Inner => {
                let cols = if shuffle_join_keys_are_supported(scalars, self.condition.keys()) {
                    shuffle_join_column_ids(scalars, self.condition.keys())
                } else {
                    Vec::new()
                };
                return PhysicalPropertySet {
                    distribution: if cols.is_empty() {
                        DistributionSpec::Any
                    } else {
                        DistributionSpec::hash_partitioned(
                            cols,
                            shuffle_source(scalars, self.condition.keys()),
                        )
                    },
                    ordering: OrderingSpec::Any,
                };
            }
            LeftOuter | LeftSemi | LeftAnti | NullAwareLeftAnti | LeftMark { .. } => 0,
            RightOuter | RightSemi | RightAnti => 1,
            FullOuter | Cross => return PhysicalPropertySet::any(),
        };
        let distribution = match children
            .get(preserved_side)
            .map(|child| &child.distribution)
        {
            Some(distribution @ DistributionSpec::HashPartitioned { .. }) => distribution.clone(),
            _ => DistributionSpec::Any,
        };
        PhysicalPropertySet {
            distribution: self.visible_distribution(distribution),
            ordering: OrderingSpec::Any,
        }
    }

    fn derive_broadcast_output(
        &self,
        scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        if preserves_left(&self.join_type) {
            self.preserve_left_output_distribution(scalars, children)
        } else {
            PhysicalPropertySet::any()
        }
    }

    fn derive_colocate_output(
        &self,
        scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        if preserves_left(&self.join_type) {
            self.preserve_left_output_distribution(scalars, children)
        } else {
            PhysicalPropertySet::any()
        }
    }

    pub(crate) fn derive_output_for_alternative(
        &self,
        scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
        alt_kind: &PropertyAlternativeKind,
    ) -> PhysicalPropertySet {
        match alt_kind {
            PropertyAlternativeKind::BroadcastJoin => {
                self.derive_broadcast_output(scalars, children)
            }
            PropertyAlternativeKind::ShuffleJoin => self.derive_shuffle_output(scalars, children),
            PropertyAlternativeKind::SingletonJoin => PhysicalPropertySet::gather(),
            PropertyAlternativeKind::Default => self.derive_output(scalars, children),
        }
    }

    fn broadcast_required_alternative() -> ChildRequirementAlternative {
        ChildRequirementAlternative {
            kind: PropertyAlternativeKind::BroadcastJoin,
            child_props: vec![PhysicalPropertySet::any(), PhysicalPropertySet::broadcast()],
        }
    }

    fn shuffle_required_alternative(
        &self,
        scalars: &ScalarArena,
        parent_required: &PhysicalPropertySet,
    ) -> ChildRequirementAlternative {
        let (left_keys, right_keys) =
            aligned_shuffle_keys(scalars, self.condition.keys(), parent_required);
        debug_assert!(!left_keys.is_empty() && !right_keys.is_empty());
        let source = shuffle_source(scalars, self.condition.keys());
        ChildRequirementAlternative {
            kind: PropertyAlternativeKind::ShuffleJoin,
            child_props: vec![
                PhysicalPropertySet {
                    distribution: DistributionSpec::HashPartitioned {
                        cols: left_keys,
                        source,
                    },
                    ordering: OrderingSpec::Any,
                },
                PhysicalPropertySet {
                    distribution: DistributionSpec::HashPartitioned {
                        cols: right_keys,
                        source,
                    },
                    ordering: OrderingSpec::Any,
                },
            ],
        }
    }

    fn singleton_required_alternative() -> ChildRequirementAlternative {
        ChildRequirementAlternative {
            kind: PropertyAlternativeKind::SingletonJoin,
            child_props: vec![PhysicalPropertySet::gather(), PhysicalPropertySet::gather()],
        }
    }

    pub(crate) fn derive_required_alternatives(
        &self,
        scalars: &ScalarArena,
        parent_required: &PhysicalPropertySet,
        num_children: usize,
    ) -> Vec<ChildRequirementAlternative> {
        if num_children != 2 {
            if self.distribution == JoinDistribution::Unknown {
                return Vec::new();
            }
            return vec![ChildRequirementAlternative::default(vec![
                PhysicalPropertySet::any();
                num_children
            ])];
        }

        if matches!(self.join_type, crate::common::JoinKind::LeftMark { .. }) {
            return match self.distribution {
                JoinDistribution::Unknown => vec![
                    Self::singleton_required_alternative(),
                    Self::broadcast_required_alternative(),
                ],
                JoinDistribution::Singleton => vec![Self::singleton_required_alternative()],
                JoinDistribution::Broadcast => vec![Self::broadcast_required_alternative()],
                JoinDistribution::Shuffle | JoinDistribution::Colocate => Vec::new(),
            };
        }
        let hash_partitionable = shuffle_join_keys_are_supported(scalars, self.condition.keys());
        let partitioned_or_singleton = || {
            if hash_partitionable {
                self.shuffle_required_alternative(scalars, parent_required)
            } else {
                Self::singleton_required_alternative()
            }
        };
        match self.distribution {
            JoinDistribution::Unknown => {
                let mut alternatives = Vec::new();
                if !hash_join_only_shuffle(self.join_type) {
                    alternatives.push(Self::broadcast_required_alternative());
                }
                // Every comparison needs a partitionable position on both inputs.
                if !hash_join_only_broadcast(self.join_type)
                    && self.join_type != crate::common::JoinKind::Cross
                    && !self.condition.keys().is_empty()
                {
                    alternatives.push(partitioned_or_singleton());
                }
                alternatives
            }
            JoinDistribution::Broadcast => {
                if hash_join_only_shuffle(self.join_type) {
                    vec![partitioned_or_singleton()]
                } else {
                    vec![Self::broadcast_required_alternative()]
                }
            }
            JoinDistribution::Shuffle => vec![partitioned_or_singleton()],
            JoinDistribution::Colocate => vec![ChildRequirementAlternative::default(
                self.derive_required(scalars, parent_required, num_children),
            )],
            JoinDistribution::Singleton => vec![Self::singleton_required_alternative()],
        }
    }
}

impl DeriveOutput for PhysicalHashJoinOp {
    fn derive_output(
        &self,
        scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        match self.distribution {
            JoinDistribution::Unknown => {
                panic!("unknown join distribution should be resolved before property derivation")
            }
            JoinDistribution::Shuffle => self.derive_shuffle_output(scalars, children),
            JoinDistribution::Broadcast => self.derive_broadcast_output(scalars, children),
            JoinDistribution::Colocate => self.derive_colocate_output(scalars, children),
            JoinDistribution::Singleton => PhysicalPropertySet::gather(),
        }
    }
}

#[cfg(test)]
mod tests;
