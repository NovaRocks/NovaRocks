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
use crate::compiler::SqlCompileError;
use crate::optimizer::operator::{
    HashJoinBuildSide, JoinDistribution, PhysicalHashJoinEqCondition, PhysicalHashJoinOp,
};
use crate::optimizer::property::{DistributionSpec, HashSource, OrderingSpec, PhysicalPropertySet};
use crate::optimizer::scalar::ScalarArena;
use arrow::datatypes::DataType;
use novarocks_scalar_types::CompileCheckpoints;

use super::{
    ChildRequirementAlternative, DeriveOutput, DeriveRequired, PropertyAlternativeKind,
    scalar_expr_to_column_id,
};

/// One actual comparison at a position in the two delivered hash tuples.
/// The ordinal keeps all non-operand facts on their original comparison.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PartitionKeyBinding {
    pub comparison: usize,
    pub columns: [ColumnId; 2],
}

// Design: ADR-0420 (docs/adr/ADR-0420-bind-partition-keys-before-costing-pruned-joins.md)
/// Each child already satisfied its own request (including any equivalent
/// column proof). Pair the requests first: a delivered operand need not occur
/// in the original condition at all.
pub(crate) fn partition_key_bindings(
    arena: &ScalarArena,
    keys: &[PhysicalHashJoinEqCondition],
    requested: &[PhysicalPropertySet],
    delivered: &[PhysicalPropertySet],
    work: &mut CompileCheckpoints<'_>,
) -> Result<Box<[PartitionKeyBinding]>, SqlCompileError> {
    fn columns(
        props: &[PhysicalPropertySet],
        side: usize,
        count: usize,
    ) -> Result<&[ColumnId], String> {
        props
            .get(side)
            .and_then(|prop| prop.distribution.hash_cols())
            .filter(|cols| cols.len() == count)
            .ok_or_else(|| format!("Partitioned join input {side} requires {count} hash keys"))
    }
    let left = columns(requested, 0, keys.len())?;
    let right = columns(requested, 1, keys.len())?;
    let actual_left = columns(delivered, 0, keys.len())?;
    let actual_right = columns(delivered, 1, keys.len())?;
    let mut unused = (0..keys.len()).collect::<Vec<_>>();
    let mut bindings = Vec::with_capacity(keys.len());
    for (i, (&l, &r)) in left.iter().zip(right).enumerate() {
        work.step()?;
        let offset = unused[i..]
            .iter()
            .position(|&ordinal| {
                let key = &keys[ordinal];
                scalar_expr_to_column_id(arena, key.left) == Some(l)
                    && scalar_expr_to_column_id(arena, key.right) == Some(r)
            })
            .ok_or_else(|| {
                format!("No unused join comparison for partition key {i} ({l:?}, {r:?})")
            })?;
        unused[i..=i + offset].rotate_right(1);
        bindings.push(PartitionKeyBinding {
            comparison: unused[i],
            columns: [actual_left[i], actual_right[i]],
        });
    }
    Ok(bindings.into_boxed_slice())
}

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
                self.by_side(PhysicalPropertySet::any(), PhysicalPropertySet::gather())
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
    /// Whether every worker may hold a full copy of the input this join builds.
    pub(in crate::optimizer) fn can_broadcast_build(&self) -> bool {
        self.join_type
            .physical()
            .build_side_can_be_broadcast(self.build_side.physical())
    }

    /// One value per input, in input order.
    fn by_side(
        &self,
        probe: PhysicalPropertySet,
        build: PhysicalPropertySet,
    ) -> Vec<PhysicalPropertySet> {
        match self.build_side {
            HashJoinBuildSide::Right => vec![probe, build],
            HashJoinBuildSide::Left => vec![build, probe],
        }
    }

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
            distribution: children
                .get(side)
                .map_or(DistributionSpec::Any, |child| child.distribution.clone()),
            ordering: OrderingSpec::Any,
        }
    }

    pub(crate) fn derive_output_for_alternative(
        &self,
        scalars: &ScalarArena,
        children: &[&PhysicalPropertySet],
        alt_kind: &PropertyAlternativeKind,
        visible: &[ColumnId],
        bindings: &[PartitionKeyBinding],
    ) -> PhysicalPropertySet {
        let inherited = match alt_kind {
            PropertyAlternativeKind::BroadcastJoin | PropertyAlternativeKind::ShuffleJoin => {
                self.inherited_output(children)
            }
            PropertyAlternativeKind::SingletonJoin => PhysicalPropertySet::gather(),
            PropertyAlternativeKind::Default => self.derive_output(scalars, children),
        };
        self.describe_output(scalars, inherited, visible, bindings)
    }

    /// Replace only hidden probe positions. Keep order and multiplicity,
    /// including when several positions end up referring to the same column.
    fn describe_output(
        &self,
        scalars: &ScalarArena,
        mut provided: PhysicalPropertySet,
        visible: &[ColumnId],
        bindings: &[PartitionKeyBinding],
    ) -> PhysicalPropertySet {
        let DistributionSpec::HashPartitioned { cols, source } = &mut provided.distribution else {
            return provided;
        };
        let algorithm = source.algorithm();
        let probe = self.build_side.probe_ordinal();
        let build = self.build_side.input_ordinal();
        let keys = self.condition.keys();
        for col in cols {
            if visible.contains(col) {
                continue;
            }
            if self.join_type != crate::common::JoinKind::Inner || self.condition.is_null_aware() {
                return PhysicalPropertySet::any();
            }
            let replacement = (0..keys.len()).find_map(|index| {
                let (key, columns) = if bindings.is_empty() {
                    // Broadcast uses the comparisons in their original order.
                    let key = &keys[index];
                    (
                        key,
                        [
                            scalar_expr_to_column_id(scalars, key.left)?,
                            scalar_expr_to_column_id(scalars, key.right)?,
                        ],
                    )
                } else {
                    let binding = &bindings[index];
                    (&keys[binding.comparison], binding.columns)
                };
                (columns[probe] == *col
                    && visible.contains(&columns[build])
                    && !key.facts.has_private_columns()
                    && novarocks_physical_plan::join_partition_keys_interchangeable(
                        algorithm,
                        key.match_relation,
                        key.null_safe,
                        scalars.value_type(key.left),
                        scalars.value_type(key.right),
                    ))
                .then_some(columns[build])
            });
            let Some(replacement) = replacement else {
                return PhysicalPropertySet::any();
            };
            *col = replacement;
        }
        provided
    }

    fn broadcast_required_alternative(&self) -> ChildRequirementAlternative {
        ChildRequirementAlternative {
            kind: PropertyAlternativeKind::BroadcastJoin,
            child_props: self.by_side(PhysicalPropertySet::any(), PhysicalPropertySet::broadcast()),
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
                    self.broadcast_required_alternative(),
                ],
                JoinDistribution::Singleton => vec![Self::singleton_required_alternative()],
                JoinDistribution::Broadcast => vec![self.broadcast_required_alternative()],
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
                if self.can_broadcast_build() {
                    alternatives.push(self.broadcast_required_alternative());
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
                if self.can_broadcast_build() {
                    vec![self.broadcast_required_alternative()]
                } else {
                    vec![partitioned_or_singleton()]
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
            JoinDistribution::Broadcast if !self.can_broadcast_build() => {
                PhysicalPropertySet::any()
            }
            JoinDistribution::Shuffle
            | JoinDistribution::Broadcast
            | JoinDistribution::Colocate => {
                let mut provided = self.inherited_output(children);
                provided.distribution = self.visible_distribution(provided.distribution);
                provided
            }
            JoinDistribution::Singleton => PhysicalPropertySet::gather(),
        }
    }
}

#[cfg(test)]
mod tests;
