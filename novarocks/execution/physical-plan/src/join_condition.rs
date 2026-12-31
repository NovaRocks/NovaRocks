// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use arrow_schema::DataType;
use novarocks_scalar_types::{JSON_CANONICAL_VIEW_FUNCTION_ID, JoinKeyMatch, ValueLogicalType};

use crate::{Distribution, EdgeId, ExprKind, Fragment, NodeKind, ValueId, ValueOrigin};

/// A complete membership comparison. Each value is evaluated on its own
/// input port. A separate predicate selects eligible pairs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct NestLoopMember<E> {
    pub probe: E,
    pub build: E,
    pub member_relation: novarocks_scalar_types::KeyRelation,
}

impl<E> NestLoopMember<E> {
    pub fn try_map<F, X>(
        self,
        mut map: impl FnMut(E) -> Result<F, X>,
    ) -> Result<NestLoopMember<F>, X> {
        Ok(NestLoopMember {
            probe: map(self.probe)?,
            build: map(self.build)?,
            member_relation: self.member_relation,
        })
    }
}

/// The closed hash-join condition, independent of expression representation.
/// `K` is the owner's ordered key collection. NULL-aware value comparisons and
/// eligibility scopes have distinct ordinal domains and must never be flattened
/// into ordinary equality or network repartition keys.
#[derive(Clone, Debug, PartialEq)]
pub enum HashJoinCondition<K, E> {
    Ordinary {
        keys: K,
        residual: Option<E>,
    },
    NullAwareEqual {
        member_relation: novarocks_scalar_types::KeyRelation,
        value_equal_keys: K,
        scope_keys: K,
        eligibility: Option<E>,
    },
}

impl<K, E> HashJoinCondition<K, E> {
    pub fn keys(&self) -> &K {
        match self {
            Self::Ordinary { keys, .. } => keys,
            Self::NullAwareEqual {
                value_equal_keys, ..
            } => value_equal_keys,
        }
    }

    /// A membership probe needs every candidate in the same scope, including
    /// NULLs and other member values. An empty scope requires a complete build.
    // Design: ADR-0473 (docs/adr/ADR-0473-plan-subqueries-at-their-consuming-relation.md)
    pub fn partition_keys(&self) -> &K {
        match self {
            Self::Ordinary { keys, .. } => keys,
            Self::NullAwareEqual { scope_keys, .. } => scope_keys,
        }
    }

    pub fn partition_keys_mut(&mut self) -> &mut K {
        match self {
            Self::Ordinary { keys, .. } => keys,
            Self::NullAwareEqual { scope_keys, .. } => scope_keys,
        }
    }

    pub fn keys_mut(&mut self) -> &mut K {
        match self {
            Self::Ordinary { keys, .. } => keys,
            Self::NullAwareEqual {
                value_equal_keys, ..
            } => value_equal_keys,
        }
    }

    pub fn scope_keys(&self) -> Option<&K> {
        match self {
            Self::Ordinary { .. } => None,
            Self::NullAwareEqual { scope_keys, .. } => Some(scope_keys),
        }
    }

    pub fn scope_keys_mut(&mut self) -> Option<&mut K> {
        match self {
            Self::Ordinary { .. } => None,
            Self::NullAwareEqual { scope_keys, .. } => Some(scope_keys),
        }
    }

    pub fn residual(&self) -> &Option<E> {
        match self {
            Self::Ordinary { residual, .. } => residual,
            Self::NullAwareEqual { eligibility, .. } => eligibility,
        }
    }

    pub fn residual_mut(&mut self) -> &mut Option<E> {
        match self {
            Self::Ordinary { residual, .. } => residual,
            Self::NullAwareEqual { eligibility, .. } => eligibility,
        }
    }

    pub fn is_null_aware(&self) -> bool {
        matches!(self, Self::NullAwareEqual { .. })
    }

    pub fn try_map<L, F, X>(
        self,
        mut keys: impl FnMut(K) -> Result<L, X>,
        mut expression: impl FnMut(E) -> Result<F, X>,
    ) -> Result<HashJoinCondition<L, F>, X> {
        Ok(match self {
            Self::Ordinary {
                keys: input,
                residual,
            } => HashJoinCondition::Ordinary {
                keys: keys(input)?,
                residual: residual.map(&mut expression).transpose()?,
            },
            Self::NullAwareEqual {
                member_relation,
                value_equal_keys,
                scope_keys,
                eligibility,
            } => HashJoinCondition::NullAwareEqual {
                member_relation,
                value_equal_keys: keys(value_equal_keys)?,
                scope_keys: keys(scope_keys)?,
                eligibility: eligibility.map(&mut expression).transpose()?,
            },
        })
    }
}

/// Local forms of a checked canonical JOIN key. The full-plan author verifies
/// the exact remote producing value for each imported key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JsonJoinKeySource {
    Project { input: ValueId },
    Exchange { edge: EdgeId, source: ValueId },
}

pub fn json_join_key_source(fragment: &Fragment, value: ValueId) -> Option<JsonJoinKeySource> {
    let value = fragment.values().get(&value)?;
    if !JoinKeyMatch::JsonCanonical.supports_typed(&value.ty, false) {
        return None;
    }
    match value.origin {
        ValueOrigin::Expr { .. } => {
            let (unit, function, args) = projected_call(fragment, value.id)?;
            let [argument] = args else {
                return None;
            };
            let input = unit.definition(*argument)?;
            let input_value = input.kind.input_value()?;
            let data = fragment.values().get(&input_value)?;
            (function.function_id.as_str() == JSON_CANONICAL_VIEW_FUNCTION_ID
                && input.ty == data.ty
                && data.ty.logical_type() == ValueLogicalType::Json
                && *data.ty.data_type() == DataType::LargeBinary
                && data.ty.nullable() == value.ty.nullable())
            .then_some(JsonJoinKeySource::Project { input: input_value })
        }
        ValueOrigin::ExchangeImport { edge, source_value } => Some(JsonJoinKeySource::Exchange {
            edge,
            source: source_value,
        }),
        _ => None,
    }
}

pub(crate) fn projected_call(
    fragment: &Fragment,
    value: ValueId,
) -> Option<(
    &crate::BoundExprSet,
    &crate::BoundFunction,
    &[crate::ExprId],
)> {
    let value = fragment.values().get(&value)?;
    let ValueOrigin::Expr { node, root } = value.origin else {
        return None;
    };
    let owner = fragment.nodes().get(&node)?;
    let NodeKind::Project { expressions } = &owner.kind else {
        return None;
    };
    if !expressions.contains(&(root, value.id)) {
        return None;
    }
    let definition = fragment.root_expression(node, root)?;
    let ExprKind::FunctionCall { function, args } = &definition.kind else {
        return None;
    };
    if definition.ty != value.ty {
        return None;
    }
    Some((fragment.unit(node)?, function, args))
}

/// Canonical join keys are private to the match. After that occurrence their
/// distribution ceases to be expressible over the published values.
pub fn retain_join_distribution_keys(
    distribution: Distribution,
    output: &[ValueId],
) -> Distribution {
    let available = match &distribution {
        Distribution::Hash { keys, .. } | Distribution::BucketShuffle { keys, .. } => {
            keys.iter().all(|key| output.contains(key))
        }
        Distribution::ConditionalKey { applies, keys, .. } => {
            output.contains(applies) && keys.iter().all(|key| output.contains(key))
        }
        _ => true,
    };
    if available {
        distribution
    } else {
        Distribution::Unconstrained
    }
}

/// Matching on these two operands proves identical hash inputs. Both
/// expressions must also be direct references to the values being exchanged.
pub fn join_partition_keys_interchangeable(
    algorithm: novarocks_scalar_types::PartitionHashAlgorithm,
    relation: JoinKeyMatch,
    null_safe: bool,
    left: &crate::ValueType,
    right: &crate::ValueType,
) -> bool {
    !null_safe
        && relation == JoinKeyMatch::Grouping
        && !matches!(
            left.data_type(),
            DataType::Float16 | DataType::Float32 | DataType::Float64
        )
        && left.data_type() == right.data_type()
        && left.value_type().kind() == right.value_type().kind()
        && relation.supports_typed(left, false)
        && relation.supports_typed(right, false)
        && algorithm.supports_partition_value_type(left)
        && algorithm.supports_partition_value_type(right)
}

// Design: ADR-0420 (docs/adr/ADR-0420-bind-partition-keys-before-costing-pruned-joins.md)
/// Check the FE's optional replacement without choosing a replacement here.
/// Private-key eligibility is known only to the planner. Both initial validation
/// and final property derivation must preserve its decision to omit a guarantee.
pub(crate) fn checked_join_output_distribution(
    fragment: &Fragment,
    node: &crate::PhysicalNode,
    inherited: Distribution,
) -> Option<Distribution> {
    let output = &node.output.columns;
    let (
        NodeKind::HashJoin {
            kind: crate::JoinKind::Inner,
            condition:
                HashJoinCondition::Ordinary {
                    keys: comparisons, ..
                },
            build_side,
            ..
        },
        Distribution::Hash { keys, scheme },
    ) = (&node.kind, &inherited)
    else {
        return Some(retain_join_distribution_keys(inherited, output));
    };
    if keys.iter().all(|key| output.contains(key)) {
        return Some(inherited);
    }
    let declared = &node.output_properties.distribution;
    let Distribution::Hash {
        keys: selected,
        scheme: selected_scheme,
    } = declared
    else {
        return (*declared == Distribution::Unconstrained).then_some(Distribution::Unconstrained);
    };
    if selected_scheme != scheme || selected.len() != keys.len() {
        return None;
    }
    for (&original, &published) in keys.iter().zip(selected.iter()) {
        if output.contains(&original) {
            if original != published {
                return None;
            }
            continue;
        }
        if !output.contains(&published) {
            return None;
        }
        let (left, right) = match build_side {
            crate::JoinSide::Right => (original, published),
            crate::JoinSide::Left => (published, original),
        };
        let left_ty = &fragment.values().get(&left)?.ty;
        let right_ty = &fragment.values().get(&right)?.ty;
        if !comparisons.iter().any(|key| {
            crate::expression_value(fragment, node.id, key.left) == Some(left)
                && crate::expression_value(fragment, node.id, key.right) == Some(right)
                && join_partition_keys_interchangeable(
                    scheme.definition.algorithm,
                    key.match_relation,
                    key.null_safe,
                    left_ty,
                    right_ty,
                )
        }) {
            return None;
        }
    }
    Some(declared.clone())
}
