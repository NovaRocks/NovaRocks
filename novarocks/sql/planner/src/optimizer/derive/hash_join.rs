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

fn shuffle_source(arena: &ScalarArena, keys: &[PhysicalHashJoinEqCondition]) -> HashSource {
    if keys.iter().any(|key| {
        novarocks_scalar_types::contains_variant(arena.value_type(key.left).value_type())
    }) {
        HashSource::VariantJoin
    } else {
        HashSource::ShuffleJoin
    }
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
    let join_source = shuffle_source(arena, eq_conditions);
    if *source != join_source
        && !(join_source == HashSource::ShuffleJoin && *source == HashSource::ShuffleSet)
    {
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

pub(in crate::optimizer) fn hash_join_only_shuffle(join_type: crate::common::JoinKind) -> bool {
    use crate::common::JoinKind::*;
    matches!(join_type, RightOuter | RightSemi | RightAnti | FullOuter)
}

fn hash_join_only_broadcast(join_type: crate::common::JoinKind) -> bool {
    use crate::common::JoinKind::*;
    matches!(join_type, NullAwareLeftAnti | LeftMark { .. })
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
                // The parent may name a build column outside the probe's scope.
                // Keep its natural partition and enforce any unmet request above.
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

    fn inherited_output(&self, children: &[&PhysicalPropertySet]) -> PhysicalPropertySet {
        use crate::common::JoinKind::*;
        use crate::optimizer::operator::HashJoinBuildSide;

        if self
            .condition
            .keys()
            .iter()
            .any(|key| key.match_relation == novarocks_scalar_types::JoinKeyMatch::JsonCanonical)
        {
            return PhysicalPropertySet::any();
        }
        // Equality can justify reusing a partition, but never changes the
        // number, order or source of the hash inputs.
        let side = match self.join_type {
            Inner => match self.build_side {
                HashJoinBuildSide::Right => 0,
                HashJoinBuildSide::Left => 1,
            },
            LeftOuter | LeftSemi | LeftAnti | NullAwareLeftAnti | LeftMark { .. } => 0,
            RightOuter | RightSemi | RightAnti => 1,
            FullOuter | Cross => return PhysicalPropertySet::any(),
        };
        PhysicalPropertySet {
            distribution: children.get(side).map_or(DistributionSpec::Any, |child| {
                self.visible_distribution(child.distribution.clone())
            }),
            ordering: OrderingSpec::Any,
        }
    }

    pub(crate) fn derive_output_for_alternative(
        &self,
        scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
        alt_kind: &PropertyAlternativeKind,
    ) -> PhysicalPropertySet {
        match alt_kind {
            PropertyAlternativeKind::BroadcastJoin | PropertyAlternativeKind::ShuffleJoin => {
                self.inherited_output(children)
            }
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
        _scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
    ) -> PhysicalPropertySet {
        match self.distribution {
            JoinDistribution::Unknown => {
                panic!("unknown join distribution should be resolved before property derivation")
            }
            JoinDistribution::Broadcast if hash_join_only_shuffle(self.join_type) => {
                PhysicalPropertySet::any()
            }
            JoinDistribution::Shuffle
            | JoinDistribution::Broadcast
            | JoinDistribution::Colocate => self.inherited_output(children),
            JoinDistribution::Singleton => PhysicalPropertySet::gather(),
        }
    }
}

#[cfg(test)]
mod tests;
