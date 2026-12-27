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

//! Ordinary SQL comparison and total identity over complete composite types.

use std::sync::Arc;

use arrow_schema::DataType;
use novarocks_failure_types::kernel_reason::MAP_KEY_INDETERMINATE;
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, ExpressionEffectContext, ExpressionEffects,
    FunctionValueType, KeyComparison, KeyRelation, OperatorFunction, PureCompileControl, ValueKind,
    ValueLogicalType, ValueTypeRef, key_domains_match_observed,
};
use novarocks_value_arrays::{
    ValueFailure,
    hash_eq::{
        BoundKeyArray, BoundKeyPair, JsonKeyStorage, KeyPreparationFailure, KeyRows,
        PreparedKeyOperations,
    },
};

use super::{ComparisonPrepareError, checked_address};
use crate::{
    AggregateStateAllocator, DataFailureReason, EvaluatedArgument, KernelEvaluationControl,
    KernelFailure, RowDataError, ScopedExpressionEffects,
    aggregate_host_allocator::HostAggregateAllocator,
    json_canonical::JsonPreparedKeys,
    kernel_control::{internal, invalid},
    kernel_input::{EvaluationCheckpoints, validate_type_observed},
};

/// Scratch allocation uses the expression caller's existing host authority.
pub struct ComparisonAllocator(HostAggregateAllocator);

impl ComparisonAllocator {
    pub fn try_new(host: Arc<dyn AggregateStateAllocator>) -> Result<Self, KernelFailure> {
        Ok(Self(HostAggregateAllocator::try_new(host)?))
    }

    pub(crate) const fn retained_bytes() -> usize {
        HostAggregateAllocator::metadata_allocation_bytes()
    }
}

/// The two input arrays stay live throughout this comparison batch.
pub struct ComparisonKeyScope<'a> {
    allocator: &'a HostAggregateAllocator,
    json: Option<JsonPreparedKeys<'a>>,
}

/// Final outcome of one demanded composite predicate. Key indeterminacy remains
/// distinct from SQL NULL until the caller places it in its row error journal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CompositeComparisonResult {
    Value(Option<bool>),
    Indeterminate,
}

impl CompositeComparisonResult {
    pub fn row_error(self, selected_ordinal: usize) -> Option<RowDataError> {
        match self {
            Self::Indeterminate => Some(RowDataError::with_reason(
                selected_ordinal,
                DataFailureReason::Domain(MAP_KEY_INDETERMINATE),
                "Map key comparison is indeterminate",
            )),
            Self::Value(_) => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct ComparisonFacts {
    nullable: bool,
    may_raise_row_error: bool,
    requires_allocator: bool,
}

impl ComparisonFacts {
    fn join(self, other: Self) -> Self {
        Self {
            nullable: self.nullable || other.nullable,
            may_raise_row_error: self.may_raise_row_error || other.may_raise_row_error,
            requires_allocator: self.requires_allocator || other.requires_allocator,
        }
    }
}

// Design: ADR-0270 (docs/adr/ADR-0270-recursive-casts-and-composite-sql-predicates.md)
/// Exact SQL composite relation after the original type author has frozen any
/// needed coercions. Each operand retains its own layout and NULL declarations.
#[derive(Clone, Debug)]
pub struct PreparedCompositeComparisonRecipe {
    left: FunctionValueType,
    right: FunctionValueType,
    left_keys: PreparedKeyOperations,
    right_keys: PreparedKeyOperations,
    facts: ComparisonFacts,
}

impl PartialEq for PreparedCompositeComparisonRecipe {
    fn eq(&self, other: &Self) -> bool {
        self.relation() == other.relation() && self.left == other.left && self.right == other.right
    }
}

impl Eq for PreparedCompositeComparisonRecipe {}

impl PreparedCompositeComparisonRecipe {
    pub fn is_composite(ty: &FunctionValueType) -> bool {
        matches!(
            ty.value_type().kind(),
            ValueKind::List(_)
                | ValueKind::FixedSizeList { .. }
                | ValueKind::Struct(_)
                | ValueKind::Map { .. }
        )
    }

    pub fn uses_typed_key_relation(ty: &FunctionValueType) -> bool {
        Self::is_composite(ty)
            || matches!(
                ty.logical_type(),
                ValueLogicalType::Color
                    | ValueLogicalType::Json
                    | ValueLogicalType::Variant
                    | ValueLogicalType::Number
            )
    }

    pub fn uses_integer_array_equality(
        operator: OperatorFunction,
        operands: [&FunctionValueType; 2],
    ) -> bool {
        matches!(
            operator,
            OperatorFunction::Equal | OperatorFunction::NotEqual
        ) && operands
            .into_iter()
            .all(super::PreparedComparisonRecipe::supports_array_equality_operand)
    }

    /// Select the recursive recipe of an already bound operator. Signed ARRAY
    /// equality uses the exact element layouts accepted by the flat recipe.
    pub fn try_new_for_operator(
        operator: OperatorFunction,
        operands @ [left, right]: [&FunctionValueType; 2],
        control: &dyn PureCompileControl,
    ) -> Result<Option<Self>, ComparisonPrepareError> {
        if Self::uses_integer_array_equality(operator, operands)
            || !operands.into_iter().any(Self::uses_typed_key_relation)
            || (operator.comparison().is_some_and(|kind| kind.is_ordering())
                && operands
                    .into_iter()
                    .all(|ty| ty.logical_type() == ValueLogicalType::Number))
        {
            return Ok(None);
        }
        let relation = match operator {
            OperatorFunction::Equal | OperatorFunction::NotEqual => KeyRelation::Equal,
            OperatorFunction::Identical | OperatorFunction::Distinct => KeyRelation::Identical,
            _ => return Err(ComparisonPrepareError::Unsupported),
        };
        Self::try_new(relation, left, right, control).map(Some)
    }

    pub fn try_new(
        relation: KeyRelation,
        left: &FunctionValueType,
        right: &FunctionValueType,
        control: &dyn PureCompileControl,
    ) -> Result<Self, ComparisonPrepareError> {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)?;
        let result = (|| {
            validate_type_observed(left, &mut work).map_err(ComparisonPrepareError::Kernel)?;
            validate_type_observed(right, &mut work).map_err(ComparisonPrepareError::Kernel)?;
            if !Self::uses_typed_key_relation(left) && !Self::uses_typed_key_relation(right) {
                return Err(ComparisonPrepareError::Unsupported);
            }
            if !key_domains_match_observed::<ComparisonPrepareError>(
                left.value_type(),
                right.value_type(),
                |units| observe_compile(&mut work, units).map_err(Into::into),
            )? {
                return Err(ComparisonPrepareError::TypeMismatch);
            }
            let mut observe = || work.step();
            let mut facts = comparison_facts(left.value_type(), &mut observe)?
                .join(comparison_facts(right.value_type(), &mut observe)?);
            if relation == KeyRelation::Identical {
                facts.nullable = false;
                facts.may_raise_row_error = false;
            }
            let mut prepare = |ty| {
                PreparedKeyOperations::prepare_with_json_and_variant_leaves_observed(
                    ty,
                    relation,
                    &mut |units| observe_compile(&mut work, units),
                )
                .map_err(|failure| match failure {
                    KeyPreparationFailure::Caller(error) => error.into(),
                    KeyPreparationFailure::Unsupported(_) => ComparisonPrepareError::Unsupported,
                })
            };
            let left_keys = prepare(left)?;
            let right_keys = prepare(right)?;
            facts.requires_allocator |= left_keys.has_json_leaves();
            Ok(Self {
                left_keys,
                right_keys,
                left: left.clone(),
                right: right.clone(),
                facts,
            })
        })();
        if result
            .as_ref()
            .is_err_and(|error: &ComparisonPrepareError| error.control_error().is_some())
        {
            return result;
        }
        work.finish()?;
        result
    }

    /// Row error possible for a selected ordinary equality domain.
    /// This is the same structural fact used by checked recipe preparation.
    pub fn equal_may_raise_row_error_observed(
        ty: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, novarocks_scalar_types::CompileControlError> {
        Ok(comparison_facts(ty.value_type(), &mut || work.step())?.may_raise_row_error)
    }

    pub fn left_type(&self) -> &FunctionValueType {
        &self.left
    }

    pub fn right_type(&self) -> &FunctionValueType {
        &self.right
    }

    pub fn relation(&self) -> KeyRelation {
        self.left_keys.relation()
    }

    pub fn nullable_result(&self) -> bool {
        self.facts.nullable
    }

    pub fn may_raise_row_error(&self) -> bool {
        self.facts.may_raise_row_error
    }

    pub fn requires_allocator(&self) -> bool {
        self.facts.requires_allocator
    }

    pub fn key_scope<'a>(
        &self,
        allocator: &'a ComparisonAllocator,
        control: &'a dyn KernelEvaluationControl,
    ) -> ComparisonKeyScope<'a> {
        ComparisonKeyScope {
            allocator: &allocator.0,
            json: self
                .left_keys
                .has_json_leaves()
                .then(|| JsonPreparedKeys::new(&allocator.0, control)),
        }
    }

    pub fn own_effects(&self, context: ExpressionEffectContext) -> ScopedExpressionEffects {
        ScopedExpressionEffects::primitive(context, self.static_own_effects())
    }

    pub fn static_own_effects(&self) -> ExpressionEffects {
        ExpressionEffects {
            may_raise_row_error: self.may_raise_row_error(),
            ..ExpressionEffects::PURE_VALUE
        }
    }

    /// The caller supplies one demanded pair and excludes inherited row errors.
    /// The key scope owns JSON keys and provides the original allocator for MAP and Variant scratch.
    #[allow(clippy::too_many_arguments)]
    pub fn compare_rows(
        &self,
        left: EvaluatedArgument<'_>,
        left_ordinal: usize,
        left_batch_row: usize,
        right: EvaluatedArgument<'_>,
        right_ordinal: usize,
        right_batch_row: usize,
        scope: Option<&mut ComparisonKeyScope<'_>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<CompositeComparisonResult, KernelFailure> {
        control.checkpoint(0)?;
        let mut work = EvaluationCheckpoints::new(control);
        let result = (|| {
            let l = checked_address(left, left_ordinal, left_batch_row, &mut work)?;
            let r = checked_address(right, right_ordinal, right_batch_row, &mut work)?;
            let pair = self.bind_pair([left, right], &mut work)?;
            self.compare_pair(&pair, (l, r), scope, &mut work)
        })();
        work.finish_result(result)
    }

    pub(super) fn has_json_leaves(&self) -> bool {
        self.left_keys.has_json_leaves()
    }

    pub(super) fn bind_pair<'a>(
        &'a self,
        [left, right]: [EvaluatedArgument<'a>; 2],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<BoundKeyPair<'a>, KernelFailure> {
        let left = bind(&self.left_keys, &self.left, left, work)?;
        let right = bind(&self.right_keys, &self.right, right, work)?;
        self.left_keys
            .pair_observed(left, right, &mut |units| observe_evaluation(work, units))
            .map_err(value_failure)
    }

    pub(super) fn compare_pair(
        &self,
        pair: &BoundKeyPair<'_>,
        (l, r): (usize, usize),
        scope: Option<&mut ComparisonKeyScope<'_>>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<CompositeComparisonResult, KernelFailure> {
        work.flush()?;
        let mut observe = |units| observe_evaluation(work, units);
        let comparison = if let Some(scope) = scope {
            let allocator = scope.allocator;
            pair.compare_in_with_json_and_variant(
                (l, r),
                allocator,
                scope
                    .json
                    .as_mut()
                    .map(|json| json as &mut dyn JsonKeyStorage<KernelFailure>),
                &mut observe,
                &mut |left, right, work| {
                    crate::variant_value::relation::equal_in(left, right, allocator, work)
                },
            )
            .map_err(|cause| {
                allocator
                    .take_recorded_failure()
                    .unwrap_or_else(|| value_failure(cause))
            })?
        } else {
            if self.left_keys.has_json_leaves() {
                return Err(invalid(
                    "JSON comparison requires its original allocation host",
                ));
            }
            pair.compare_observed(
                l,
                r,
                &mut |_| Err(invalid("composite comparison requires its allocation host")),
                &mut observe,
            )
            .map_err(value_failure)?
        };
        Ok(match (self.relation(), comparison) {
            (_, KeyComparison::True) => CompositeComparisonResult::Value(Some(true)),
            (_, KeyComparison::False) => CompositeComparisonResult::Value(Some(false)),
            (KeyRelation::Equal, KeyComparison::Unknown) => CompositeComparisonResult::Value(None),
            (KeyRelation::Equal, KeyComparison::Indeterminate) => {
                CompositeComparisonResult::Indeterminate
            }
            (KeyRelation::Identical, _) => {
                return Err(internal("composite identity produced an uncertain result"));
            }
        })
    }

    pub(super) fn result_nullable_observed(
        ty: &FunctionValueType,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, novarocks_scalar_types::CompileControlError> {
        Ok(comparison_facts(ty.value_type(), &mut || work.step())?.nullable)
    }
}

fn comparison_facts<E>(
    ty: &ValueTypeRef,
    observe: &mut impl FnMut() -> Result<(), E>,
) -> Result<ComparisonFacts, E> {
    observe()?;
    let root = ComparisonFacts {
        nullable: ty.nullable() || matches!(ty.kind(), ValueKind::Scalar(DataType::Null)),
        ..ComparisonFacts::default()
    };
    Ok(match ty.kind() {
        ValueKind::List(child) | ValueKind::FixedSizeList { item: child, .. } => {
            root.join(comparison_facts(child, observe)?)
        }
        ValueKind::Struct(fields) => {
            let mut result = root;
            for field in fields.iter() {
                result = result.join(comparison_facts(field.value_type(), observe)?);
            }
            result
        }
        ValueKind::Map { key, .. } if matches!(key.kind(), ValueKind::Scalar(DataType::Null)) => {
            // MAP(UNKNOWN, V) cannot have an actual non-NULL entry key.
            root
        }
        ValueKind::Map { key, value } => {
            let keys = comparison_facts(key, observe)?;
            let values = comparison_facts(value, observe)?;
            ComparisonFacts {
                nullable: root.nullable || values.nullable,
                may_raise_row_error: keys.nullable
                    || keys.may_raise_row_error
                    || values.may_raise_row_error,
                requires_allocator: true,
            }
        }
        ValueKind::Nominal(ValueLogicalType::Variant) => ComparisonFacts {
            requires_allocator: true,
            ..root
        },
        _ => root,
    })
}

fn bind<'a>(
    keys: &'a PreparedKeyOperations,
    expected: &FunctionValueType,
    argument: EvaluatedArgument<'a>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<BoundKeyArray<'a>, KernelFailure> {
    if let Some(constant) = argument.constant_value() {
        let actual = constant.value_type();
        if (actual.nullable() && !expected.nullable())
            || !actual.same_physical_binding_ignoring_root_nullability_observed(expected, || {
                work.step()
            })?
        {
            return Err(invalid(
                "composite comparison constant differs from its frozen value type",
            ));
        }
    }
    keys.bind_observed(argument.array(), KeyRows::All, &mut |units| {
        observe_evaluation(work, units)
    })
    .map_err(value_failure)
}

fn observe_compile(
    work: &mut CompileCheckpoints<'_>,
    units: usize,
) -> Result<(), novarocks_scalar_types::CompileControlError> {
    for _ in 0..units {
        work.step()?;
    }
    Ok(())
}

fn observe_evaluation(
    work: &mut EvaluationCheckpoints<'_>,
    units: usize,
) -> Result<(), KernelFailure> {
    if units == 0 {
        return work.flush();
    }
    for _ in 0..units {
        work.step()?;
    }
    Ok(())
}

fn value_failure(cause: ValueFailure<KernelFailure>) -> KernelFailure {
    match cause {
        ValueFailure::Caller(error) => error,
        ValueFailure::Value(error) => KernelFailure::from(
            crate::array_projection::ArrayProjectionFailure::Value(error),
        ),
    }
}
