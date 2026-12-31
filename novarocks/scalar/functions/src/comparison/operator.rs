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

//! Comparison semantics shared by the scalar operator and row adapters.

use super::*;
use crate::FunctionBindingError;
use novarocks_scalar_types::OperatorFunction;
use novarocks_value_arrays::decode::PreparedTemporalArray;
use novarocks_value_arrays::hash_eq::BoundKeyPair;

/// A selected SQL predicate. Ordinary floating operators obey IEEE comparison,
/// while identity additionally equates NaNs.
#[derive(Debug, Clone)]
pub struct PreparedOperatorComparison {
    operator: OperatorFunction,
    recipe: Recipe,
}

#[derive(Debug, Clone)]
enum Recipe {
    Ordinary(PreparedComparisonRecipe),
    Composite(PreparedCompositeComparisonRecipe),
    Ordering {
        order: ExtremaOrder,
        operands: [FunctionValueType; 2],
        comparison: ComparisonOperator,
        nullable: bool,
    },
}

impl PreparedOperatorComparison {
    /// Derive the Boolean declaration before implementation selection. This
    /// inspects nested NULL facts only and does not prepare any key operations.
    pub fn result_nullable_observed(
        operator: OperatorFunction,
        operands: [&FunctionValueType; 2],
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<bool, FunctionBindingError> {
        if operator.is_null_safe_comparison() {
            return Ok(false);
        }
        if operator.comparison().is_none() {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
        for operand in operands {
            if PreparedCompositeComparisonRecipe::result_nullable_observed(operand, work)
                .map_err(FunctionBindingError::Control)?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn try_new(
        operator: OperatorFunction,
        operands: [&FunctionValueType; 2],
        control: &dyn PureCompileControl,
    ) -> Result<Self, FunctionBindingError> {
        if let Some(comparison) = operator.comparison().filter(|op| op.is_ordering())
            && operands
                .into_iter()
                .any(PreparedCompositeComparisonRecipe::is_composite)
        {
            let mut work =
                CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
                    .map_err(FunctionBindingError::Control)?;
            let [left, right] = operands;
            if !left
                .same_physical_binding_ignoring_root_nullability_observed(right, || work.step())
                .map_err(FunctionBindingError::Control)?
            {
                return Err(FunctionBindingError::NoMatchingOverload);
            }
            let source = if right.nullable() { right } else { left };
            let order = ExtremaOrder::prepare_orderable(source, || work.step())
                .map_err(FunctionBindingError::Control)?
                .ok_or(FunctionBindingError::NoMatchingOverload)?;
            let nullable = Self::result_nullable_observed(operator, operands, &mut work)?;
            work.finish().map_err(FunctionBindingError::Control)?;
            return Ok(Self {
                operator,
                recipe: Recipe::Ordering {
                    order,
                    operands: operands.map(Clone::clone),
                    comparison,
                    nullable,
                },
            });
        }
        let recipe = match composite_comparison_recipe(operator, operands, control)? {
            Some(recipe) => Recipe::Composite(recipe),
            None => Recipe::Ordinary(comparison_recipe(operator, operands, control)?),
        };
        Ok(Self { operator, recipe })
    }

    pub fn nullable_result(&self) -> bool {
        !self.operator.is_null_safe_comparison()
            && match &self.recipe {
                Recipe::Ordering { nullable, .. } => *nullable,
                Recipe::Ordinary(recipe) => recipe.nullable_result(),
                Recipe::Composite(recipe) => recipe.nullable_result(),
            }
    }

    pub fn may_raise_row_error(&self) -> bool {
        matches!(&self.recipe, Recipe::Composite(recipe) if recipe.may_raise_row_error())
    }

    pub fn requires_allocator(&self) -> bool {
        matches!(&self.recipe, Recipe::Composite(recipe) if recipe.requires_allocator())
    }

    pub fn has_json_leaves(&self) -> bool {
        matches!(&self.recipe, Recipe::Composite(recipe) if recipe.has_json_leaves())
    }

    pub(crate) fn bind<'a>(
        &'a self,
        arguments: [EvaluatedArgument<'a>; 2],
        allocator: Option<&'a ComparisonAllocator>,
        control: &'a dyn KernelEvaluationControl,
    ) -> Result<BoundOperatorComparison<'a>, KernelFailure> {
        control.checkpoint(0)?;
        let mut work = EvaluationCheckpoints::new(control);
        let mut scope = None;
        let pair = match &self.recipe {
            Recipe::Composite(recipe) => {
                if recipe.requires_allocator() {
                    let host = allocator.ok_or_else(|| {
                        invalid("Typed key comparison requires its allocation host")
                    })?;
                    scope = Some(recipe.key_scope(host, control));
                }
                Pair::Composite(recipe, recipe.bind_pair(arguments, &mut work)?)
            }
            Recipe::Ordering { operands, .. } => {
                for (argument, expected) in arguments.into_iter().zip(operands) {
                    if let Some(constant) = argument.constant_value()
                        && !constant
                            .value_type()
                            .same_physical_binding_ignoring_root_nullability_observed(
                                expected,
                                || work.step(),
                            )?
                    {
                        return Err(invalid(
                            "ordered comparison constant differs from its frozen type",
                        ));
                    }
                    if !arrow_data_types_exact_observed(
                        argument.array().data_type(),
                        expected.data_type(),
                        || work.step(),
                    )? {
                        return Err(invalid(
                            "ordered comparison carrier differs from its frozen type",
                        ));
                    }
                }
                Pair::Ordinary
            }
            Recipe::Ordinary(recipe) => {
                let operands = [&recipe.left, &recipe.right];
                for (argument, expected) in arguments.into_iter().zip(operands) {
                    if let Some(constant) = argument.constant_value()
                        && !constant
                            .value_type()
                            .same_physical_binding_ignoring_root_nullability_observed(
                                expected,
                                || work.step(),
                            )?
                    {
                        return Err(invalid(
                            "comparison constant differs from its frozen value type",
                        ));
                    }
                    check_carrier(argument, expected, &mut work)?;
                }
                let [left, right] = arguments.map(|arg| arg.array().as_ref());
                match recipe.algorithm {
                    Algorithm::Flat(FlatLeaf::Float32) => Pair::Real(cast(left)?, cast(right)?),
                    Algorithm::Flat(FlatLeaf::Float64) => Pair::Double(cast(left)?, cast(right)?),
                    Algorithm::Flat(FlatLeaf::Temporal(ty)) => {
                        let bind = |array, nullable| {
                            PreparedTemporalArray::bind(ty, array, nullable)
                                .map_err(|error| internal(&error.to_string()))
                        };
                        Pair::Temporal(
                            bind(left, recipe.left.nullable())?,
                            bind(right, recipe.right.nullable())?,
                        )
                    }
                    _ => Pair::Ordinary,
                }
            }
        };
        work.finish()?;
        Ok(BoundOperatorComparison {
            prepared: self,
            arguments,
            pair,
            scope,
            control,
        })
    }
}

enum Pair<'a> {
    Ordinary,
    Real(&'a Float32Array, &'a Float32Array),
    Double(&'a Float64Array, &'a Float64Array),
    Temporal(PreparedTemporalArray<'a>, PreparedTemporalArray<'a>),
    Composite(&'a PreparedCompositeComparisonRecipe, BoundKeyPair<'a>),
}

/// Borrow the exact operands, comparison scratch and control for this call.
/// Deferring address resolution preserves sparse and compact positions.
pub(crate) struct BoundOperatorComparison<'a> {
    prepared: &'a PreparedOperatorComparison,
    arguments: [EvaluatedArgument<'a>; 2],
    pair: Pair<'a>,
    scope: Option<ComparisonKeyScope<'a>>,
    control: &'a dyn KernelEvaluationControl,
}

impl BoundOperatorComparison<'_> {
    pub(crate) fn compare(
        &mut self,
        ordinal: usize,
        batch_row: usize,
    ) -> Result<CompositeComparisonResult, KernelFailure> {
        self.control.checkpoint(0)?;
        let mut work = EvaluationCheckpoints::new(self.control);
        let [left, right] = self.arguments;
        let l = checked_address(left, ordinal, batch_row, &mut work)?;
        let r = checked_address(right, ordinal, batch_row, &mut work)?;
        let operator = self.prepared.operator;
        let outcome = if let Pair::Composite(recipe, pair) = &self.pair {
            let result = recipe.compare_pair(pair, (l, r), self.scope.as_mut(), &mut work)?;
            match result {
                CompositeComparisonResult::Value(Some(value))
                    if matches!(
                        operator,
                        OperatorFunction::NotEqual | OperatorFunction::Distinct
                    ) =>
                {
                    CompositeComparisonResult::Value(Some(!value))
                }
                other => other,
            }
        } else if let Recipe::Ordering {
            order,
            comparison,
            operands,
            ..
        } = &self.prepared.recipe
        {
            let left = left.array().as_ref();
            let right = right.array().as_ref();
            if (left.is_null(l) && !operands[0].nullable())
                || (right.is_null(r) && !operands[1].nullable())
            {
                return Err(invalid(
                    "non-null comparison argument contains a selected NULL",
                ));
            }
            CompositeComparisonResult::Value(order.predicate(
                (left, l),
                (right, r),
                *comparison,
                &mut work,
            )?)
        } else {
            CompositeComparisonResult::Value(self.compare_ordinary(l, r, &mut work)?)
        };
        work.finish_result(Ok(outcome))
    }

    fn compare_ordinary(
        &self,
        l: usize,
        r: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Option<bool>, KernelFailure> {
        let Recipe::Ordinary(recipe) = &self.prepared.recipe else {
            return Err(invalid("Expected a flat comparison recipe"));
        };
        let operator = self.prepared.operator;
        let [left, right] = self.arguments.map(|arg| arg.array().as_ref());
        let null =
            |array: &dyn Array, row| array.data_type() == &DataType::Null || array.is_null(row);
        let (ln, rn) = (null(left, l), null(right, r));
        if recipe.algorithm != Algorithm::Flat(FlatLeaf::Null)
            && (ln && !recipe.left.nullable() || rn && !recipe.right.nullable())
        {
            return Err(invalid(
                "non-null comparison argument contains a selected NULL",
            ));
        }
        work.step()?;
        let value = match &self.pair {
            Pair::Real(..) | Pair::Double(..) if ln || rn => None,
            Pair::Real(left, right) => Some(compare_float(
                operator,
                recipe.operator,
                left.value(l),
                right.value(r),
                f32::is_nan,
            )),
            Pair::Double(left, right) => Some(compare_float(
                operator,
                recipe.operator,
                left.value(l),
                right.value(r),
                f64::is_nan,
            )),
            Pair::Temporal(left, right) => {
                let l = left
                    .relation_key(l)
                    .map_err(|error| internal(&error.to_string()))?;
                let r = right
                    .relation_key(r)
                    .map_err(|error| internal(&error.to_string()))?;
                l.zip(r).map(|(l, r)| recipe.operator.apply(l.cmp(&r)))
            }
            Pair::Ordinary => recipe.compare_values(left, l, right, r, work)?,
            Pair::Composite(..) => unreachable!("composite pair has its own key operation"),
        };
        if operator.is_null_safe_comparison() {
            Ok(Some(
                value.unwrap_or(ln && rn) ^ (operator == OperatorFunction::Distinct),
            ))
        } else {
            Ok(value)
        }
    }
}

fn compare_float<T: Copy + PartialOrd>(
    operator: OperatorFunction,
    comparison: ComparisonOperator,
    left: T,
    right: T,
    is_nan: impl Fn(T) -> bool,
) -> bool {
    if operator.is_null_safe_comparison() {
        left == right || (is_nan(left) && is_nan(right))
    } else {
        ieee_float_comparison(comparison, left, right)
    }
}

fn composite_comparison_recipe(
    operator: OperatorFunction,
    operands: [&FunctionValueType; 2],
    control: &dyn PureCompileControl,
) -> Result<Option<PreparedCompositeComparisonRecipe>, FunctionBindingError> {
    PreparedCompositeComparisonRecipe::try_new_for_operator(operator, operands, control).map_err(
        |error: ComparisonPrepareError| match error.control_error() {
            Some(error) => FunctionBindingError::Control(error),
            None => FunctionBindingError::NoMatchingOverload,
        },
    )
}

pub(crate) fn comparison_recipe(
    operator: OperatorFunction,
    [left, right]: [&FunctionValueType; 2],
    control: &dyn PureCompileControl,
) -> Result<PreparedComparisonRecipe, FunctionBindingError> {
    let comparison = if operator.is_null_safe_comparison() {
        use DataType::*;
        if left.value_type().temporal().is_none()
            && left.logical_type() != ValueLogicalType::IpAddress
            && !matches!(
                left.data_type(),
                Null | Boolean
                    | Int8
                    | Int16
                    | Int32
                    | Int64
                    | Float32
                    | Float64
                    | Utf8
                    | Utf8View
                    | Binary
                    | BinaryView
                    | Date32
                    | Timestamp(_, None)
                    | Decimal128(..)
                    | Decimal256(..)
            )
        {
            return Err(FunctionBindingError::NoMatchingOverload);
        }
        ComparisonOperator::Eq
    } else {
        operator
            .comparison()
            .ok_or(FunctionBindingError::NoMatchingOverload)?
    };
    PreparedComparisonRecipe::try_new(comparison, left, right, control).map_err(|error| {
        error.control_error().map_or(
            FunctionBindingError::NoMatchingOverload,
            FunctionBindingError::Control,
        )
    })
}

#[cfg(test)]
mod tests;
