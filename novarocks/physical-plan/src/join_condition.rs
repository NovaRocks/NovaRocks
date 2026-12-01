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
use novarocks_type_contract::{JSON_CANONICAL_VIEW_FUNCTION_ID, JoinKeyMatch, ValueLogicalType};

use crate::{Distribution, EdgeId, ExprKind, Fragment, NodeKind, ValueId, ValueOrigin};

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
                value_equal_keys,
                scope_keys,
                eligibility,
            } => HashJoinCondition::NullAwareEqual {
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
    json_join_key_source_observed(fragment, value, &mut || {
        Ok::<_, std::convert::Infallible>(())
    })
    .expect("plain JSON key proof cannot refuse control")
}

pub(crate) fn json_join_key_source_observed<E>(
    fragment: &Fragment,
    value: ValueId,
    observe: &mut impl FnMut() -> Result<(), E>,
) -> Result<Option<JsonJoinKeySource>, E> {
    observe()?;
    let Some(value) = fragment.values().get(&value) else {
        return Ok(None);
    };
    if !JoinKeyMatch::JsonCanonical.supports_typed(&value.ty, false) {
        return Ok(None);
    }
    let source = match value.origin {
        ValueOrigin::Expr { .. } => {
            let Some((unit, function, [argument])) =
                projected_call_observed(fragment, value.id, observe)?
            else {
                return Ok(None);
            };
            let Some((input, input_value, data)) = (|| {
                let input = unit.definition(*argument)?;
                let input_value = input.kind.input_value()?;
                Some((input, input_value, fragment.values().get(&input_value)?))
            })() else {
                return Ok(None);
            };
            (function.function_id.as_str() == JSON_CANONICAL_VIEW_FUNCTION_ID
                && input
                    .ty
                    .exactly_equals_checked_observed(&data.ty, &mut *observe)?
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
    };
    Ok(source)
}

pub(crate) type ProjectedCall<'a> = (
    &'a crate::BoundExprSet,
    &'a crate::BoundFunction,
    &'a [crate::ExprId],
);

pub(crate) fn projected_call_observed<'a, E>(
    fragment: &'a Fragment,
    value: ValueId,
    observe: &mut impl FnMut() -> Result<(), E>,
) -> Result<Option<ProjectedCall<'a>>, E> {
    observe()?;
    let Some((value, node, root, expressions)) = (|| {
        let value = fragment.values().get(&value)?;
        let ValueOrigin::Expr { node, root } = value.origin else {
            return None;
        };
        let owner = fragment.nodes().get(&node)?;
        let NodeKind::Project { expressions } = &owner.kind else {
            return None;
        };
        Some((value, node, root, expressions))
    })() else {
        return Ok(None);
    };
    for expression in expressions {
        observe()?;
        if *expression != (root, value.id) {
            continue;
        }
        let Some((unit, definition)) = (|| {
            let unit = fragment.unit(node)?;
            Some((unit, unit.definition(unit.root(root)?.definition)?))
        })() else {
            return Ok(None);
        };
        let ExprKind::FunctionCall { function, args } = &definition.kind else {
            return Ok(None);
        };
        return Ok(definition
            .ty
            .exactly_equals_checked_observed(&value.ty, &mut *observe)?
            .then_some((unit, function, args)));
    }
    Ok(None)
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
