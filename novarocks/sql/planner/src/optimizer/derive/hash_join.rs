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
        novarocks_type_contract::contains_variant(arena.value_type(key.left).value_type())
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

fn shuffle_join_eq_condition_is_supported(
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
            let variant = novarocks_type_contract::contains_variant(left.value_type())
                || novarocks_type_contract::contains_variant(right.value_type());
            !variant
                || (left.value_type().kind() == right.value_type().kind()
                    && novarocks_type_contract::PartitionHashAlgorithm::NativeVariantV1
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
            distribution,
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
            .any(|key| key.match_relation == novarocks_type_contract::JoinKeyMatch::JsonCanonical)
        {
            return PhysicalPropertySet::any();
        }
        // Only an inner join publishes equality between both output keys.
        // A preserved side keeps its chosen child's actual partition facts,
        // including the key order aligned for the parent's requirements.
        let preserved_side = match self.join_type {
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
            distribution,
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
                    distribution: DistributionSpec::hash_partitioned(left_keys, source),
                    ordering: OrderingSpec::Any,
                },
                PhysicalPropertySet {
                    distribution: DistributionSpec::hash_partitioned(right_keys, source),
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
                // DistributionSpec currently models shuffle keys as strict
                // ColumnIds. Expression and null-safe equality keys need a
                // richer shuffle representation before they can safely use
                // this optional partitioned alternative.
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
mod tests {
    use super::*;
    use crate::analysis::{ExprKind, JoinKind, TypedExpr};
    use crate::column_id::ColumnId;
    use crate::optimizer::derive::PropertyAlternativeKind;
    use crate::optimizer::property::HashSource;
    use crate::optimizer::scalar::ScalarArena;

    use crate::planner::optimizer_bridge::scalar::intern_typed;
    use std::ops::{Deref, DerefMut};

    fn col(id: u32) -> TypedExpr {
        col_with_type(id, arrow::datatypes::DataType::Int64)
    }

    fn col_with_type(id: u32, data_type: arrow::datatypes::DataType) -> TypedExpr {
        TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: ColumnId(id),
                qualifier: None,
                column: format!("c{id}"),
            },
            value_type: novarocks_type_contract::FunctionValueType::new(data_type, false),
        }
    }

    fn nested_col(id: u32) -> TypedExpr {
        TypedExpr {
            kind: ExprKind::Nested(novarocks_sql_parser::ast::AstBox::new(col(id))),
            value_type: novarocks_type_contract::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                false,
            ),
        }
    }

    fn cast_col(id: u32, target: arrow::datatypes::DataType) -> TypedExpr {
        let input = col(id);
        TypedExpr {
            kind: ExprKind::Cast {
                cast_mode: None,
                expr: novarocks_sql_parser::ast::AstBox::new(input),
                target: target.clone(),
                decimal_overflow_policy: novarocks_type_contract::DecimalOverflowPolicy::OutputNull,
            },
            value_type: novarocks_type_contract::FunctionValueType::new(target, false),
        }
    }

    struct TestHashJoinOp {
        scalars: ScalarArena,
        op: PhysicalHashJoinOp,
    }

    impl Deref for TestHashJoinOp {
        type Target = PhysicalHashJoinOp;

        fn deref(&self) -> &Self::Target {
            &self.op
        }
    }

    impl DerefMut for TestHashJoinOp {
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.op
        }
    }

    impl TestHashJoinOp {
        fn derive_output(&self, children: &[&PhysicalPropertySet]) -> PhysicalPropertySet {
            self.op.derive_output(&self.scalars, children)
        }

        fn derive_required(
            &self,
            parent_required: &PhysicalPropertySet,
            num_children: usize,
        ) -> Vec<PhysicalPropertySet> {
            self.op
                .derive_required(&self.scalars, parent_required, num_children)
        }

        fn derive_required_alternatives(
            &self,
            parent_required: &PhysicalPropertySet,
            num_children: usize,
        ) -> Vec<ChildRequirementAlternative> {
            self.op
                .derive_required_alternatives(&self.scalars, parent_required, num_children)
        }
    }

    fn eq(left: TypedExpr, right: TypedExpr) -> (TypedExpr, TypedExpr, bool) {
        (left, right, false)
    }

    fn null_safe_eq(left: TypedExpr, right: TypedExpr) -> (TypedExpr, TypedExpr, bool) {
        (left, right, true)
    }

    fn join_op(
        join_type: JoinKind,
        eq_conditions: Vec<(TypedExpr, TypedExpr, bool)>,
        distribution: JoinDistribution,
    ) -> TestHashJoinOp {
        let mut scalars = ScalarArena::new();
        let eq_conditions = eq_conditions
            .into_iter()
            .map(|(left, right, null_safe)| PhysicalHashJoinEqCondition {
                left: intern_typed(
                    &mut scalars,
                    &left,
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap(),
                right: intern_typed(
                    &mut scalars,
                    &right,
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap(),
                null_safe,
                match_relation: novarocks_type_contract::JoinKeyMatch::Grouping,
            })
            .collect();
        TestHashJoinOp {
            scalars,
            op: PhysicalHashJoinOp {
                join_type,
                build_side: crate::optimizer::operator::exact_hash_join_build_side(join_type)
                    .expect("hash-join property fixture uses a legal join kind"),
                distribution,
                condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                    keys: eq_conditions,
                    residual: None,
                },
            },
        }
    }

    fn broadcast_inner(eq_left: u32, eq_right: u32) -> TestHashJoinOp {
        join_op(
            JoinKind::Inner,
            vec![eq(col(eq_left), col(eq_right))],
            JoinDistribution::Broadcast,
        )
    }

    #[test]
    fn mark_hash_join_offers_only_singleton_and_broadcast_and_preserves_probe() {
        let mark = JoinKind::LeftMark { mark: ColumnId(99) };
        let op = join_op(mark, vec![eq(col(10), col(20))], JoinDistribution::Unknown);
        let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
        assert_eq!(alternatives.len(), 2);
        assert_eq!(alternatives[0].kind, PropertyAlternativeKind::SingletonJoin);
        assert_eq!(alternatives[1].kind, PropertyAlternativeKind::BroadcastJoin);
        let broadcast = join_op(
            mark,
            vec![eq(col(10), col(20))],
            JoinDistribution::Broadcast,
        );
        let probe = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
            ordering: OrderingSpec::Any,
        };
        assert_eq!(
            broadcast.derive_output(&[&probe, &PhysicalPropertySet::gather()]),
            probe
        );
        for distribution in [JoinDistribution::Shuffle, JoinDistribution::Colocate] {
            let rejected = join_op(mark, vec![eq(col(10), col(20))], distribution);
            assert!(
                rejected
                    .derive_required_alternatives(&PhysicalPropertySet::any(), 2)
                    .is_empty()
            );
        }
    }

    #[test]
    fn hash_join_broadcast_inner_preserves_left_distribution() {
        let op = broadcast_inner(10, 20);
        let left_out = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
            ordering: OrderingSpec::Any,
        };
        let right_out = PhysicalPropertySet::gather();
        let out = op.derive_output(&[&left_out, &right_out]);
        assert_eq!(
            out.distribution,
            DistributionSpec::shuffle_agg([ColumnId(10), ColumnId(20)])
        );
        assert_eq!(out.ordering, OrderingSpec::Any);
    }

    #[test]
    fn hash_join_broadcast_inner_does_not_advertise_shuffle_join_distribution() {
        let op = broadcast_inner(10, 20);
        let left_out = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_join([ColumnId(10)]),
            ordering: OrderingSpec::Any,
        };
        let right_out = PhysicalPropertySet::gather();
        let out = op.derive_output(&[&left_out, &right_out]);
        assert_eq!(out.distribution, DistributionSpec::Any);
        assert_eq!(out.ordering, OrderingSpec::Any);
    }

    #[test]
    fn hash_join_unknown_distribution_enumerates_implementation_alternatives() {
        let op = join_op(
            JoinKind::Inner,
            vec![eq(col(10), col(20))],
            JoinDistribution::Unknown,
        );

        let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
        assert_eq!(alternatives.len(), 2);
        assert_eq!(alternatives[0].kind, PropertyAlternativeKind::BroadcastJoin);
        assert_eq!(
            alternatives[0].child_props[0].distribution,
            DistributionSpec::Any
        );
        assert_eq!(
            alternatives[0].child_props[1].distribution,
            DistributionSpec::Broadcast
        );
        assert_eq!(alternatives[1].kind, PropertyAlternativeKind::ShuffleJoin);
        assert_eq!(
            alternatives[1].child_props[0].distribution,
            DistributionSpec::shuffle_join([ColumnId(10)])
        );
        assert_eq!(
            alternatives[1].child_props[1].distribution,
            DistributionSpec::shuffle_join([ColumnId(20)])
        );
    }

    #[test]
    fn hash_join_unknown_distribution_uses_singleton_for_expression_keys() {
        let op = join_op(
            JoinKind::Inner,
            vec![eq(col(10), col(20)), eq(nested_col(11), nested_col(21))],
            JoinDistribution::Unknown,
        );

        let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
        assert_eq!(alternatives.len(), 2);
        assert_eq!(alternatives[0].kind, PropertyAlternativeKind::BroadcastJoin);
        assert_eq!(alternatives[1].kind, PropertyAlternativeKind::SingletonJoin);
        assert_eq!(
            alternatives[1].child_props,
            vec![PhysicalPropertySet::gather(), PhysicalPropertySet::gather()]
        );
    }

    #[test]
    fn canonical_json_join_projects_private_shuffle_keys_but_keeps_broadcast_available() {
        let mut op = join_op(
            JoinKind::Inner,
            vec![
                eq(col(10), col(20)),
                eq(
                    col_with_type(11, DataType::BinaryView),
                    col_with_type(21, DataType::BinaryView),
                ),
            ],
            JoinDistribution::Unknown,
        );
        op.condition.keys_mut()[1].match_relation =
            novarocks_type_contract::JoinKeyMatch::JsonCanonical;

        let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
        assert_eq!(alternatives[0].kind, PropertyAlternativeKind::BroadcastJoin);
        let partitioned = &alternatives[1];
        assert_eq!(partitioned.kind, PropertyAlternativeKind::ShuffleJoin);
        assert_eq!(
            partitioned.child_props[0].distribution,
            DistributionSpec::shuffle_join([ColumnId(10), ColumnId(11)])
        );
        assert_eq!(
            partitioned.child_props[1].distribution,
            DistributionSpec::shuffle_join([ColumnId(20), ColumnId(21)])
        );
        assert_eq!(
            op.op.derive_output_for_alternative(
                &op.scalars,
                &[&partitioned.child_props[0], &partitioned.child_props[1]],
                &partitioned.kind,
            ),
            PhysicalPropertySet::any(),
        );
    }

    #[test]
    fn hash_join_unknown_distribution_includes_shuffle_for_null_safe_keys() {
        let op = join_op(
            JoinKind::Inner,
            vec![null_safe_eq(col(10), col(20)), eq(col(11), col(21))],
            JoinDistribution::Unknown,
        );

        let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
        assert_eq!(alternatives.len(), 2);
        assert_eq!(alternatives[0].kind, PropertyAlternativeKind::BroadcastJoin);
        assert_eq!(alternatives[1].kind, PropertyAlternativeKind::ShuffleJoin);
        assert_eq!(
            alternatives[1].child_props[0].distribution,
            DistributionSpec::shuffle_join([ColumnId(10), ColumnId(11)])
        );
        assert_eq!(
            alternatives[1].child_props[1].distribution,
            DistributionSpec::shuffle_join([ColumnId(20), ColumnId(21)])
        );
    }

    #[test]
    fn hash_join_unknown_right_outer_uses_shuffle_only() {
        let op = join_op(
            JoinKind::RightOuter,
            vec![eq(col(10), col(20))],
            JoinDistribution::Unknown,
        );

        assert_eq!(
            op.build_side,
            crate::optimizer::operator::HashJoinBuildSide::Left
        );
        let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
        assert_eq!(alternatives.len(), 1);
        assert_eq!(alternatives[0].kind, PropertyAlternativeKind::ShuffleJoin);
        assert_eq!(
            alternatives[0].child_props[0].distribution,
            DistributionSpec::shuffle_join([ColumnId(10)])
        );
        assert_eq!(
            alternatives[0].child_props[1].distribution,
            DistributionSpec::shuffle_join([ColumnId(20)])
        );
    }

    #[test]
    fn hash_join_legacy_concrete_distribution_limits_alternatives() {
        let mut op = join_op(
            JoinKind::Inner,
            vec![eq(col(10), col(20))],
            JoinDistribution::Broadcast,
        );

        let broadcast = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
        assert_eq!(broadcast.len(), 1);
        assert_eq!(broadcast[0].kind, PropertyAlternativeKind::BroadcastJoin);

        op.join_type = crate::analysis::JoinKind::RightOuter;
        let right_outer_broadcast = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
        assert_eq!(right_outer_broadcast.len(), 1);
        assert_eq!(
            right_outer_broadcast[0].kind,
            PropertyAlternativeKind::ShuffleJoin
        );

        op.join_type = crate::analysis::JoinKind::Inner;
        op.distribution = JoinDistribution::Shuffle;
        let shuffle = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
        assert_eq!(shuffle.len(), 1);
        assert_eq!(shuffle[0].kind, PropertyAlternativeKind::ShuffleJoin);

        op.distribution = JoinDistribution::Colocate;
        let colocate = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
        assert_eq!(colocate.len(), 1);
        assert_eq!(colocate[0].kind, PropertyAlternativeKind::Default);
    }

    #[test]
    fn hash_join_shuffle_alternative_aligns_with_parent_required_order() {
        let op = join_op(
            JoinKind::Inner,
            vec![eq(col(10), col(20)), eq(col(11), col(21))],
            JoinDistribution::Unknown,
        );
        let parent = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_join([ColumnId(11), ColumnId(10)]),
            ordering: OrderingSpec::Any,
        };

        let alternatives = op.derive_required_alternatives(&parent, 2);
        let shuffle = alternatives
            .iter()
            .find(|alt| alt.kind == PropertyAlternativeKind::ShuffleJoin)
            .expect("shuffle alternative");

        assert_eq!(
            shuffle.child_props[0].distribution,
            DistributionSpec::shuffle_join([ColumnId(11), ColumnId(10)])
        );
        assert_eq!(
            shuffle.child_props[1].distribution,
            DistributionSpec::shuffle_join([ColumnId(21), ColumnId(20)])
        );
    }

    #[test]
    fn hash_join_shuffle_alignment_rejects_duplicate_eq_pair_matches() {
        let op = join_op(
            JoinKind::Inner,
            vec![eq(col(10), col(20)), eq(col(11), col(21))],
            JoinDistribution::Unknown,
        );
        let parent = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_join([ColumnId(10), ColumnId(20)]),
            ordering: OrderingSpec::Any,
        };

        let alternatives = op.derive_required_alternatives(&parent, 2);
        let shuffle = alternatives
            .iter()
            .find(|alt| alt.kind == PropertyAlternativeKind::ShuffleJoin)
            .expect("shuffle alternative");
        assert_eq!(
            shuffle.child_props[0].distribution,
            DistributionSpec::shuffle_join([ColumnId(10), ColumnId(11)])
        );
        assert_eq!(
            shuffle.child_props[1].distribution,
            DistributionSpec::shuffle_join([ColumnId(20), ColumnId(21)])
        );
    }

    #[test]
    fn hash_join_shuffle_alignment_rejects_duplicate_single_side_keys() {
        let op = join_op(
            JoinKind::Inner,
            vec![eq(col(10), col(20)), eq(col(10), col(21))],
            JoinDistribution::Unknown,
        );
        let parent = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_join([ColumnId(20), ColumnId(21)]),
            ordering: OrderingSpec::Any,
        };

        let alternatives = op.derive_required_alternatives(&parent, 2);
        let shuffle = alternatives
            .iter()
            .find(|alt| alt.kind == PropertyAlternativeKind::ShuffleJoin)
            .expect("shuffle alternative");
        assert_eq!(
            shuffle.child_props[0].distribution,
            DistributionSpec::shuffle_join([ColumnId(10), ColumnId(10)])
        );
        assert_eq!(
            shuffle.child_props[1].distribution,
            DistributionSpec::shuffle_join([ColumnId(20), ColumnId(21)])
        );
    }

    #[test]
    fn hash_join_shuffle_alignment_rejects_mixed_side_parent_keys() {
        let op = join_op(
            JoinKind::Inner,
            vec![eq(col(10), col(20)), eq(col(11), col(21))],
            JoinDistribution::Unknown,
        );
        let parent = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_join([ColumnId(10), ColumnId(21)]),
            ordering: OrderingSpec::Any,
        };

        let alternatives = op.derive_required_alternatives(&parent, 2);
        let shuffle = alternatives
            .iter()
            .find(|alt| alt.kind == PropertyAlternativeKind::ShuffleJoin)
            .expect("shuffle alternative");
        assert_eq!(
            shuffle.child_props[0].distribution,
            DistributionSpec::shuffle_join([ColumnId(10), ColumnId(11)])
        );
        assert_eq!(
            shuffle.child_props[1].distribution,
            DistributionSpec::shuffle_join([ColumnId(20), ColumnId(21)])
        );
    }

    #[test]
    fn hash_join_right_outer_alternatives_are_shuffle_only() {
        let op = join_op(
            JoinKind::RightOuter,
            vec![eq(col(10), col(20))],
            JoinDistribution::Unknown,
        );

        let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
        assert_eq!(alternatives.len(), 1);
        assert_eq!(alternatives[0].kind, PropertyAlternativeKind::ShuffleJoin);
    }

    #[test]
    fn hash_join_right_outer_cast_key_does_not_emit_half_shuffle() {
        let op = join_op(
            JoinKind::RightOuter,
            vec![eq(col(10), cast_col(20, arrow::datatypes::DataType::Int64))],
            JoinDistribution::Unknown,
        );

        let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
        assert_eq!(alternatives.len(), 1);
        assert_eq!(alternatives[0].kind, PropertyAlternativeKind::SingletonJoin);
        assert_eq!(
            alternatives[0].child_props[0].distribution,
            DistributionSpec::Gather
        );
        assert_eq!(
            alternatives[0].child_props[1].distribution,
            DistributionSpec::Gather
        );
    }

    #[test]
    fn hash_join_unknown_string_int_key_uses_singleton_fallback() {
        let op = join_op(
            JoinKind::Inner,
            vec![eq(
                col_with_type(10, arrow::datatypes::DataType::Utf8),
                col_with_type(20, arrow::datatypes::DataType::Int32),
            )],
            JoinDistribution::Unknown,
        );

        let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
        assert_eq!(alternatives.len(), 2);
        assert_eq!(alternatives[0].kind, PropertyAlternativeKind::BroadcastJoin);
        assert_eq!(alternatives[1].kind, PropertyAlternativeKind::SingletonJoin);
    }

    #[test]
    fn hash_join_forced_shuffle_mixed_type_key_becomes_singleton() {
        let op = join_op(
            JoinKind::RightOuter,
            vec![eq(
                col_with_type(10, arrow::datatypes::DataType::Utf8),
                col_with_type(20, arrow::datatypes::DataType::Int32),
            )],
            JoinDistribution::Shuffle,
        );

        let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
        assert_eq!(alternatives.len(), 1);
        assert_eq!(alternatives[0].kind, PropertyAlternativeKind::SingletonJoin);
        assert_eq!(
            alternatives[0].child_props,
            vec![PhysicalPropertySet::gather(), PhysicalPropertySet::gather()]
        );
    }

    #[test]
    fn hash_join_mixed_integer_key_uses_singleton_instead_of_shuffle() {
        let op = join_op(
            JoinKind::Inner,
            vec![eq(
                col_with_type(10, arrow::datatypes::DataType::Int32),
                col_with_type(20, arrow::datatypes::DataType::Int64),
            )],
            JoinDistribution::Unknown,
        );

        let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
        let singleton = alternatives
            .iter()
            .find(|alt| alt.kind == PropertyAlternativeKind::SingletonJoin)
            .expect("mixed integer keys require an explicit common cast before shuffle");
        assert_eq!(
            singleton.child_props[0].distribution,
            DistributionSpec::Gather
        );
        assert_eq!(
            singleton.child_props[1].distribution,
            DistributionSpec::Gather
        );
    }

    #[test]
    fn hash_join_right_semi_anti_and_full_alternatives_are_shuffle_only() {
        for join_type in [
            crate::analysis::JoinKind::RightSemi,
            crate::analysis::JoinKind::RightAnti,
            crate::analysis::JoinKind::FullOuter,
        ] {
            let op = join_op(
                join_type,
                vec![eq(col(10), col(20))],
                JoinDistribution::Unknown,
            );

            let alternatives = op.derive_required_alternatives(&PhysicalPropertySet::any(), 2);
            assert_eq!(alternatives.len(), 1, "join_type={join_type:?}");
            assert_eq!(
                alternatives[0].kind,
                PropertyAlternativeKind::ShuffleJoin,
                "join_type={join_type:?}"
            );
        }
    }

    #[test]
    fn required_input_shuffle_join() {
        let left_key = TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: ColumnId(6),
                qualifier: Some("a".into()),
                column: "id".into(),
            },
            value_type: novarocks_type_contract::FunctionValueType::new(
                arrow::datatypes::DataType::Int32,
                false,
            ),
        };
        let right_key = TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: ColumnId(7),
                qualifier: Some("b".into()),
                column: "id".into(),
            },
            value_type: novarocks_type_contract::FunctionValueType::new(
                arrow::datatypes::DataType::Int32,
                false,
            ),
        };
        let op = join_op(
            JoinKind::Inner,
            vec![eq(left_key, right_key)],
            JoinDistribution::Shuffle,
        );
        let reqs = op.derive_required(&PhysicalPropertySet::any(), 2);
        assert_eq!(reqs.len(), 2);

        // Shuffle children must be partitioned by their own side of each eq
        // pair. Mixing both sides into each child is unsafe for qualified
        // self-joins because fragment building may resolve the other side by
        // name and create a different physical hash key.
        for (side_label, req, expected) in [
            ("left", &reqs[0], ColumnId(6)),
            ("right", &reqs[1], ColumnId(7)),
        ] {
            match &req.distribution {
                DistributionSpec::HashPartitioned { cols, source } => {
                    assert_eq!(*source, HashSource::ShuffleJoin);
                    assert_eq!(cols.as_slice(), &[expected], "{side_label} side");
                }
                other => panic!(
                    "expected HashPartitioned for {} side, got {:?}",
                    side_label, other
                ),
            }
        }
    }

    #[test]
    fn shuffle_join_output_and_requirements_use_same_interleaved_key_order() {
        let op = join_op(
            JoinKind::Inner,
            vec![eq(col(10), col(20)), eq(col(11), col(21))],
            JoinDistribution::Shuffle,
        );
        let expected = DistributionSpec::shuffle_join([
            ColumnId(10),
            ColumnId(20),
            ColumnId(11),
            ColumnId(21),
        ]);

        let out = op.derive_output(&[&PhysicalPropertySet::any(), &PhysicalPropertySet::any()]);
        match &out.distribution {
            DistributionSpec::HashPartitioned { cols, source } => {
                assert_eq!(*source, HashSource::ShuffleJoin);
                assert_eq!(
                    cols.as_slice(),
                    &[ColumnId(10), ColumnId(20), ColumnId(11), ColumnId(21)]
                );
            }
            other => panic!("expected ShuffleJoin interleaved output key, got {other:?}"),
        }
        assert_eq!(out.distribution, expected);

        let reqs = op.derive_required(&PhysicalPropertySet::any(), 2);
        assert_eq!(reqs.len(), 2);
        for (req, expected_cols) in [
            (&reqs[0], &[ColumnId(10), ColumnId(11)][..]),
            (&reqs[1], &[ColumnId(20), ColumnId(21)][..]),
        ] {
            match &req.distribution {
                DistributionSpec::HashPartitioned { cols, source } => {
                    assert_eq!(*source, HashSource::ShuffleJoin);
                    assert_eq!(cols.as_slice(), expected_cols);
                }
                other => panic!("expected ShuffleJoin side-specific required key, got {other:?}"),
            }
        }
    }

    // ── Broadcast non-preserves-left → output stays Any ─────────────────────

    fn broadcast_with_type(jk: crate::analysis::JoinKind) -> TestHashJoinOp {
        join_op(jk, vec![eq(col(10), col(20))], JoinDistribution::Broadcast)
    }

    #[test]
    fn hash_join_broadcast_right_outer_returns_any() {
        let op = broadcast_with_type(crate::analysis::JoinKind::RightOuter);
        let left_out = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
            ordering: OrderingSpec::Any,
        };
        let out = op.derive_output(&[&left_out, &PhysicalPropertySet::gather()]);
        assert_eq!(out.distribution, DistributionSpec::Any);
    }

    #[test]
    fn hash_join_broadcast_right_semi_returns_any() {
        let op = broadcast_with_type(crate::analysis::JoinKind::RightSemi);
        let left_out = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
            ordering: OrderingSpec::Any,
        };
        let out = op.derive_output(&[&left_out, &PhysicalPropertySet::gather()]);
        assert_eq!(out.distribution, DistributionSpec::Any);
    }

    #[test]
    fn hash_join_broadcast_right_anti_returns_any() {
        let op = broadcast_with_type(crate::analysis::JoinKind::RightAnti);
        let left_out = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
            ordering: OrderingSpec::Any,
        };
        let out = op.derive_output(&[&left_out, &PhysicalPropertySet::gather()]);
        assert_eq!(out.distribution, DistributionSpec::Any);
    }

    #[test]
    fn hash_join_broadcast_full_outer_returns_any() {
        let op = broadcast_with_type(crate::analysis::JoinKind::FullOuter);
        let left_out = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
            ordering: OrderingSpec::Any,
        };
        let out = op.derive_output(&[&left_out, &PhysicalPropertySet::gather()]);
        assert_eq!(out.distribution, DistributionSpec::Any);
    }

    // ── Task 18: Colocate preserves-left + negative ───────────────────────────

    fn colocate_inner(eq_left: u32, eq_right: u32) -> TestHashJoinOp {
        join_op(
            JoinKind::Inner,
            vec![eq(col(eq_left), col(eq_right))],
            JoinDistribution::Colocate,
        )
    }

    #[test]
    fn hash_join_colocate_inner_preserves_left_distribution() {
        let op = colocate_inner(10, 20);
        let left_out = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
            ordering: OrderingSpec::Any,
        };
        let right_out = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(20)]),
            ordering: OrderingSpec::Any,
        };
        let out = op.derive_output(&[&left_out, &right_out]);
        // Like Broadcast preserves-left, Colocate enriches the left's
        // HashPartitioned with its eq-equivalence partner so a downstream
        // requirement on either side of the eq pair is satisfied.
        match &out.distribution {
            DistributionSpec::HashPartitioned { cols, source } => {
                assert_eq!(*source, HashSource::ShuffleAgg);
                let ids: std::collections::HashSet<ColumnId> = cols.iter().copied().collect();
                assert!(
                    ids.contains(&ColumnId(10)),
                    "expected ColumnId(10), got {ids:?}"
                );
                assert!(
                    ids.contains(&ColumnId(20)),
                    "expected ColumnId(20), got {ids:?}"
                );
            }
            other => panic!("expected HashPartitioned([10, 20]), got {other:?}"),
        }
    }

    #[test]
    fn hash_join_colocate_right_outer_returns_any() {
        let mut op = colocate_inner(10, 20);
        op.join_type = crate::analysis::JoinKind::RightOuter;
        let left_out = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
            ordering: OrderingSpec::Any,
        };
        let right_out = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(20)]),
            ordering: OrderingSpec::Any,
        };
        let out = op.derive_output(&[&left_out, &right_out]);
        assert_eq!(out.distribution, DistributionSpec::Any);
    }

    // ── Broadcast required: never propagates HashPart to left ───────────────
    //
    // A Broadcast join's left-required is now always Any (gather-on-right).
    // Pushing parent's HashPart([X]) into the LEFT child was unsafe: when
    // CBO swapped the children (or when the parent's required col is the
    // RIGHT side of the eq under ambiguous orient_eq_pair), the enforcer
    // ended up over a child whose logical scope did not contain X.
    // derive_output's preserves-left eq-equivalence enrichment lets the
    // join's output satisfy the parent natively; if not, the enforcer is
    // placed on the join's output (where every column the parent named is
    // in scope).

    #[test]
    fn hash_join_broadcast_required_never_pushes_hash_to_left() {
        let op = broadcast_inner(10, 20);
        let parent = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
            ordering: OrderingSpec::Any,
        };
        let reqs = op.derive_required(&parent, 2);
        assert_eq!(reqs[0].distribution, DistributionSpec::Any);
        assert_eq!(reqs[1].distribution, DistributionSpec::Gather);
    }

    #[test]
    fn hash_join_broadcast_required_does_not_push_gather() {
        let op = broadcast_inner(10, 20);
        let parent = PhysicalPropertySet::gather();
        let reqs = op.derive_required(&parent, 2);
        assert_eq!(reqs[0].distribution, DistributionSpec::Any);
        assert_eq!(reqs[1].distribution, DistributionSpec::Gather);
    }

    #[test]
    fn hash_join_broadcast_required_right_outer_returns_any_gather() {
        let op = broadcast_with_type(crate::analysis::JoinKind::RightOuter);
        let parent = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
            ordering: OrderingSpec::Any,
        };
        let reqs = op.derive_required(&parent, 2);
        assert_eq!(reqs[0].distribution, DistributionSpec::Any);
        assert_eq!(reqs[1].distribution, DistributionSpec::Gather);
    }

    #[test]
    fn hash_join_colocate_required_returns_any_any() {
        let op = colocate_inner(10, 20);
        let parent = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
            ordering: OrderingSpec::Any,
        };
        let reqs = op.derive_required(&parent, 2);
        assert_eq!(reqs[0].distribution, DistributionSpec::Any);
        assert_eq!(reqs[1].distribution, DistributionSpec::Any);
    }

    // ── eq-equivalence enrichment of derive_output ─────────────────────────

    #[test]
    fn broadcast_output_left_any_stays_any() {
        // No HashPartitioned to enrich → output should pass through unchanged.
        let op = broadcast_inner(10, 20);
        let left_out = PhysicalPropertySet::any();
        let right_out = PhysicalPropertySet::gather();
        let out = op.derive_output(&[&left_out, &right_out]);
        assert_eq!(out.distribution, DistributionSpec::Any);
    }

    #[test]
    fn broadcast_output_left_hash_preserves_eq_enriched_distribution() {
        let op = broadcast_inner(10, 20);
        let left_out = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(10), ColumnId(20)]),
            ordering: OrderingSpec::Any,
        };
        let right_out = PhysicalPropertySet::gather();
        let out = op.derive_output(&[&left_out, &right_out]);
        assert_eq!(
            out.distribution,
            DistributionSpec::shuffle_agg([ColumnId(10), ColumnId(20)])
        );
    }

    #[test]
    fn broadcast_output_right_eq_hash_preserves_eq_enriched_distribution() {
        let op = broadcast_inner(10, 20);
        let left_out = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(20)]),
            ordering: OrderingSpec::Any,
        };
        let right_out = PhysicalPropertySet::gather();
        let out = op.derive_output(&[&left_out, &right_out]);
        assert_eq!(
            out.distribution,
            DistributionSpec::shuffle_agg([ColumnId(20), ColumnId(10)])
        );
    }

    #[test]
    fn shuffle_output_is_symmetric_over_eq_cols() {
        // Shuffle's output's HashPartitioned vector must contain BOTH sides
        // of every eq pair — a shuffle partitions both inputs on their
        // respective eq columns, so the output is hash-equivalent in either.
        let op = join_op(
            JoinKind::Inner,
            vec![eq(col(10), col(20))],
            JoinDistribution::Shuffle,
        );
        let out = op.derive_output(&[&PhysicalPropertySet::any(), &PhysicalPropertySet::any()]);
        match &out.distribution {
            DistributionSpec::HashPartitioned { cols, source } => {
                assert_eq!(*source, HashSource::ShuffleJoin);
                let ids: std::collections::HashSet<ColumnId> = cols.iter().copied().collect();
                assert!(ids.contains(&ColumnId(10)));
                assert!(ids.contains(&ColumnId(20)));
            }
            other => panic!("expected HashPartitioned([10, 20]), got {other:?}"),
        }
    }
    #[test]
    fn outer_and_selection_shuffle_outputs_keep_only_published_partition_keys() {
        for (kind, expected) in [
            (JoinKind::LeftOuter, vec![ColumnId(10)]),
            (JoinKind::LeftSemi, vec![ColumnId(10)]),
            (JoinKind::LeftAnti, vec![ColumnId(10)]),
            (JoinKind::NullAwareLeftAnti, vec![ColumnId(10)]),
            (JoinKind::RightOuter, vec![ColumnId(20)]),
            (JoinKind::RightSemi, vec![ColumnId(20)]),
            (JoinKind::RightAnti, vec![ColumnId(20)]),
        ] {
            let op = join_op(kind, vec![eq(col(10), col(20))], JoinDistribution::Shuffle);
            let left = PhysicalPropertySet {
                distribution: DistributionSpec::shuffle_join([ColumnId(10)]),
                ordering: OrderingSpec::Any,
            };
            let right = PhysicalPropertySet {
                distribution: DistributionSpec::shuffle_join([ColumnId(20)]),
                ordering: OrderingSpec::Any,
            };
            let out = op.derive_output(&[&left, &right]);
            assert_eq!(
                out.distribution,
                DistributionSpec::shuffle_join(expected),
                "{kind:?}"
            );
            assert_eq!(
                op.derive_output(&[&PhysicalPropertySet::any(), &PhysicalPropertySet::any()])
                    .distribution,
                DistributionSpec::Any,
                "{kind:?}: absent facts grant no partition property"
            );
        }
        let full = join_op(
            JoinKind::FullOuter,
            vec![eq(col(10), col(20))],
            JoinDistribution::Shuffle,
        );
        assert_eq!(
            full.derive_output(&[&PhysicalPropertySet::any(), &PhysicalPropertySet::any()])
                .distribution,
            DistributionSpec::Any
        );
    }

    #[test]
    fn null_extended_keys_require_original_downstream_group_and_join_enforcers() {
        use crate::optimizer::derive::{EnforcerKind, needed_enforcers};
        // With an empty non-preserved input, distinct preserved keys still
        // hash to different partitions while every extended key is NULL.
        for (kind, preserved, extended) in [
            (JoinKind::LeftOuter, ColumnId(10), ColumnId(20)),
            (JoinKind::RightOuter, ColumnId(20), ColumnId(10)),
        ] {
            let op = join_op(kind, vec![eq(col(10), col(20))], JoinDistribution::Shuffle);
            let left = PhysicalPropertySet {
                distribution: DistributionSpec::shuffle_join([ColumnId(10)]),
                ordering: OrderingSpec::Any,
            };
            let right = PhysicalPropertySet {
                distribution: DistributionSpec::shuffle_join([ColumnId(20)]),
                ordering: OrderingSpec::Any,
            };
            let out = op.derive_output(&[&left, &right]);
            for required_distribution in [
                DistributionSpec::shuffle_agg([extended]),
                DistributionSpec::shuffle_join([extended]),
            ] {
                let required = PhysicalPropertySet {
                    distribution: required_distribution.clone(),
                    ordering: OrderingSpec::Any,
                };
                assert!(
                    !out.satisfies(&required),
                    "{kind:?}: NULL extension must not satisfy {required:?}"
                );
                assert!(
                    matches!(needed_enforcers(&required, &out).as_slice(), [EnforcerKind::Distribution(distribution)] if *distribution == required_distribution)
                );
            }
            assert!(out.satisfies(&PhysicalPropertySet {
                distribution: DistributionSpec::shuffle_agg([preserved]),
                ordering: OrderingSpec::Any
            }));
        }
        let op = broadcast_with_type(JoinKind::LeftOuter);
        let out = op.derive_output(&[
            &PhysicalPropertySet {
                distribution: DistributionSpec::shuffle_agg([ColumnId(10)]),
                ordering: OrderingSpec::Any,
            },
            &PhysicalPropertySet::broadcast(),
        ]);
        assert_eq!(
            out.distribution,
            DistributionSpec::shuffle_agg([ColumnId(10)])
        );
        let extended = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(20)]),
            ordering: OrderingSpec::Any,
        };
        assert!(!out.satisfies(&extended));
        assert!(matches!(
            needed_enforcers(&extended, &out).as_slice(),
            [EnforcerKind::Distribution(_)]
        ));
    }
    #[test]
    fn right_outer_shuffle_output_retains_chosen_parent_aligned_composite_key_order() {
        use crate::optimizer::derive::{EnforcerKind, needed_enforcers};
        let op = join_op(
            JoinKind::RightOuter,
            vec![eq(col(10), col(20)), eq(col(11), col(21))],
            JoinDistribution::Unknown,
        );
        let parent = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_join([ColumnId(21), ColumnId(20)]),
            ordering: OrderingSpec::Any,
        };
        let alternatives = op.derive_required_alternatives(&parent, 2);
        let [alternative] = alternatives.as_slice() else {
            panic!("right outer keeps one original shuffle alternative")
        };
        assert_eq!(alternative.kind, PropertyAlternativeKind::ShuffleJoin);
        assert_eq!(
            alternative.child_props[0].distribution,
            DistributionSpec::shuffle_join([ColumnId(11), ColumnId(10)])
        );
        assert_eq!(alternative.child_props[1].distribution, parent.distribution);
        let children = alternative.child_props.iter().collect::<Vec<_>>();
        let out = op
            .op
            .derive_output_for_alternative(&op.scalars, &children, &alternative.kind);
        assert_eq!(out.distribution, parent.distribution);
        assert!(out.satisfies(&parent));
        let reordered = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_join([ColumnId(20), ColumnId(21)]),
            ordering: OrderingSpec::Any,
        };
        assert!(!out.satisfies(&reordered));
        assert!(matches!(
            needed_enforcers(&reordered, &out).as_slice(),
            [EnforcerKind::Distribution(_)]
        ));
        // Keep the original chosen hash source, rather than reauthoring it.
        let chosen = PhysicalPropertySet {
            distribution: DistributionSpec::shuffle_agg([ColumnId(21), ColumnId(20)]),
            ordering: OrderingSpec::Any,
        };
        let out = op.op.derive_output_for_alternative(
            &op.scalars,
            &[&alternative.child_props[0], &chosen],
            &alternative.kind,
        );
        assert_eq!(out.distribution, chosen.distribution);
    }
}
