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

//! Exact internal value conversions selected by the original FE type owner.
//!
//! Every family explicitly declares its domains and conversion semantics.
//! Common coercion is exact-selection only; ordinary carrier casts stay separate.
//! Binding requires an explicit complete target; there is no default target,
//! name-based source classification or decimal error-policy default. The
//! structural binder uses the existing bounded FVT validation, not a resource
//! admission or cooperative compilation receipt.

use crate::binding_control;
mod pattern;
mod typed;
pub use pattern::Conversion;

/// Only a selected ordinary widening preserves a predicate boundary. A TRY
/// conversion with the same source and target still has its own semantics.
pub fn is_lossless_temporal_widening(
    function: &FunctionId,
    selected: &FunctionBindingSelection,
    source: &FunctionValueType,
    target: &FunctionValueType,
) -> bool {
    let pattern = crate::authoring::ExactPattern::Conversion(Conversion::TemporalWiden);
    Conversion::temporal(source, target, false) == Some(Conversion::TemporalWiden)
        && (!source.nullable() || target.nullable())
        && pattern.function_id().as_ref() == Ok(function)
        && pattern.identity().as_ref() == Ok(&selected.overload)
        && matches!(selected.argument_types.as_ref(), [FunctionArgumentType::Value(ty)] if ty == source)
        && matches!(&selected.result_type, FunctionResultType::Scalar(ty) if ty == target)
        && selected.aggregate.is_none()
}

use novarocks_scalar_types::{CompileCheckpoints, PureCompileControl};
use std::sync::Arc;

use crate::{
    FunctionArgument, FunctionArgumentType, FunctionBindingError, FunctionBindingRequest,
    FunctionBindingSelection, FunctionId, FunctionResultType, FunctionValueType,
    authoring::ExactPattern,
};
use arrow_schema::DataType;
use novarocks_scalar_types::{ValueLogicalType, arrow_data_types_exact};
pub const VALUE_CONVERSION_NAME: &str = "__value_domain_conversion";
/// Only a checked writer assignment can request this shape-preserving path.
pub fn temporal_write_assignment_matches(
    source: &FunctionValueType,
    target: &FunctionValueType,
    control: &dyn PureCompileControl,
) -> Result<bool, FunctionBindingError> {
    binding_control::scope(control, |work| {
        relation_observed(Conversion::TemporalWriteAssignment, source, target, work)
    })
}
mod largeint_decimal;
pub use largeint_decimal::DecimalRecipe;

/// Truncate the source coefficient under its declared scale. Zero survives
/// even if the scale factor itself cannot be represented.
pub fn decimal_to_largeint(
    value: arrow_buffer::i256,
    scale: i8,
    step: impl FnMut() -> Result<(), crate::KernelFailure>,
) -> Result<Option<i128>, crate::KernelFailure> {
    if value == arrow_buffer::i256::ZERO {
        return Ok(Some(0));
    }
    crate::cast::decimal_integral_coefficient(value, scale, step)
}

/// Author one explicit ARRAY common coercion from the installed declaration.
/// Automatic nominal conversion selection never chooses this family.
pub fn resolve_array_common_coercion_binding(
    catalog: &crate::EngineFunctionCatalog,
    argument: &FunctionArgument,
    target: &FunctionValueType,
    control: &dyn PureCompileControl,
) -> Result<crate::ResolvedFunctionBinding, FunctionBindingError> {
    ExactPattern::Conversion(Conversion::ArrayCommon).resolve(
        catalog,
        FunctionBindingRequest {
            arguments: std::slice::from_ref(argument),
            logical_argument_count: 1,
            expected_result_type: Some(target),
        },
        control,
    )
}

// Assignment may need an intermediate carrier before a same-domain CAST.
// This checks the domain relation only. Installation and selection still
// require the original catalogue, the complete request and its control.
fn recipe_family(
    source: &FunctionValueType,
    target: &FunctionValueType,
) -> Result<Conversion, FunctionBindingError> {
    use Conversion::*;
    let candidate = match (
        source.logical_type(),
        target.logical_type(),
        source.data_type(),
        target.data_type(),
    ) {
        (_, _, DataType::Null, _) => NullLift,
        (_, ValueLogicalType::JsonPath, _, _) => TextJsonPath,
        (ValueLogicalType::LargeInt, _, _, dt) => match dt {
            DataType::Decimal128(..) | DataType::Decimal256(..) => LargeIntDecimal,
            DataType::Float32 | DataType::Float64 => LargeIntFloat,
            DataType::Utf8 => LargeIntText,
            _ => LargeIntSigned,
        },
        (_, ValueLogicalType::LargeInt, dt, _) => match dt {
            DataType::Boolean => BooleanLargeInt,
            DataType::Decimal128(..) => Decimal128LargeInt,
            DataType::Decimal256(..) => Decimal256LargeInt,
            DataType::Float32 => Float32LargeInt,
            DataType::Float64 => Float64LargeInt,
            DataType::Utf8 | DataType::Utf8View => TextLargeInt,
            _ => SignedLargeInt,
        },
        _ => Conversion::temporal(source, target, false).unwrap_or(OpaqueBinary),
    };
    relation(candidate, source, target)
        .then_some(candidate)
        .ok_or(FunctionBindingError::NoMatchingOverload)
}

/// Same-domain carrier coercion remains with the existing type owner. A
/// decided logical-domain change must be admitted by the exact conversion
/// owner; untyped NULL does not establish a domain and follows the variable.
pub(crate) fn assignment_domains_authorized_with_construction<E>(
    source: &FunctionValueType,
    target: &FunctionValueType,
    creation: &mut crate::scalar_construction::ScalarConstruction<'_, E>,
) -> Result<bool, crate::scalar_construction::Failure<E>> {
    match conversion_intermediate_type_with_construction(source, target, creation) {
        Ok(_) => Ok(true),
        Err(crate::scalar_construction::OwnerFailure::Binding(_)) => Ok(false),
        Err(crate::scalar_construction::OwnerFailure::Construction(error)) => match error {
            crate::scalar_construction::Failure::ValueType(_)
            | crate::scalar_construction::Failure::Rule(_) => Ok(false),
            error => Err(error),
        },
    }
}
/// Return the exact first conversion result for a two-stage assignment. The
/// source-owned field names, nullability and metadata survive this first stage;
/// an ordinary same-domain carrier CAST may then reach `target`. `None` means
/// no decided domain changes. Physical NULL has an explicit lift binding too:
/// the eager child is evaluated before the strict typed-NULL result protocol.
/// The FE still supplies its actual decimal policy
/// to that CAST; this helper does not choose one or install either kernel.
pub fn conversion_intermediate_type(
    source: &FunctionValueType,
    target: &FunctionValueType,
) -> Result<Option<FunctionValueType>, FunctionBindingError> {
    conversion_intermediate_type_with_construction(
        source,
        target,
        &mut crate::scalar_construction::ScalarConstruction::<std::convert::Infallible>::new(
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            None,
        ),
    )
    .map_err(crate::scalar_construction::OwnerFailure::into_pure)
}
pub(super) fn conversion_intermediate_type_with_construction<E>(
    source: &FunctionValueType,
    target: &FunctionValueType,
    creation: &mut crate::scalar_construction::ScalarConstruction<'_, E>,
) -> Result<Option<FunctionValueType>, crate::scalar_construction::OwnerFailure<E>> {
    source
        .validate()
        .map_err(|_| invalid("invalid assignment source type"))?;
    target
        .validate()
        .map_err(|_| invalid("invalid assignment target type"))?;
    if source.nullable() && !target.nullable() {
        return Err(invalid("assignment target cannot narrow source nullability").into());
    }
    if source.data_type() == &DataType::Null && source.logical_type() == ValueLogicalType::Physical
    {
        recipe_family(source, target)?;
        return Ok(Some(target.clone()));
    }
    if source.logical_type() == target.logical_type()
        && typed::domains_preserved(source.value_type(), target.value_type())
    {
        return Ok(None);
    }
    if recipe_family(source, target).is_ok() {
        return Ok(Some(target.clone()));
    }
    let intermediate = if source.logical_type() == ValueLogicalType::LargeInt
        && source.data_type() == &DataType::FixedSizeBinary(16)
        && target.logical_type() == ValueLogicalType::Physical
        && target.data_type() == &DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None)
        && target.nullable()
    {
        // Original LARGEINT -> DATETIME is checked i128 -> i64, followed by
        // the existing numeric calendar grammar. Construct the intermediate
        // with this caller's actual owner; no same-carrier nominal erasure or
        // new conversion family is authorized by this composition.
        creation.value(DataType::Int64, true, ValueLogicalType::Physical)?
    } else {
        typed::same_shape_intermediate_with_construction(source, target, creation)?
    };
    recipe_family(source, &intermediate)?;
    if intermediate.logical_type() != target.logical_type()
        || (intermediate.nullable() && !target.nullable())
        || !typed::domains_preserved(intermediate.value_type(), target.value_type())
        || !(arrow_data_types_exact(intermediate.data_type(), target.data_type())
            || arrow_cast::can_cast_types(intermediate.data_type(), target.data_type()))
    {
        return Err(invalid(
            "conversion intermediate cannot reach the selected same-domain carrier target",
        )
        .into());
    }
    Ok(Some(intermediate))
}

fn invalid(message: &str) -> FunctionBindingError {
    FunctionBindingError::InvalidBinding(message.into())
}

fn signed(value: &FunctionValueType) -> bool {
    matches!(
        value.value_type().kind(),
        novarocks_scalar_types::ValueKind::Scalar(
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        )
    )
}

pub fn decimal_to_largeint_can_overflow(data_type: &DataType) -> bool {
    match data_type {
        DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
            // The complete signed range contains every coefficient with at most 38 digits.
            i16::from(*precision) - i16::from(*scale) > 38
        }
        _ => true,
    }
}

/// Match the exact selected family directly. No resolution replay is used by
/// frozen validation. In particular FixedSizeBinary16 is not a numeric source.
fn relation(id: Conversion, source: &FunctionValueType, target: &FunctionValueType) -> bool {
    if let Some((_, safe)) = id.temporal_mode() {
        return (!safe || target.nullable())
            && (!source.nullable() || target.nullable())
            && Conversion::temporal(source, target, safe) == Some(id);
    }
    match id {
        Conversion::OpaqueBinary => typed::same_shape_pair(source, target, &mut || Ok(()))
            .ok()
            .flatten()
            .is_some_and(|changed| changed),
        Conversion::SignedLargeInt => {
            signed(source)
                && target.logical_type() == ValueLogicalType::LargeInt
                && target.data_type() == &DataType::FixedSizeBinary(16)
        }
        Conversion::BooleanLargeInt
        | Conversion::Decimal128LargeInt
        | Conversion::Decimal256LargeInt
        | Conversion::Float32LargeInt
        | Conversion::Float64LargeInt => {
            source.logical_type() == ValueLogicalType::Physical
                && target.logical_type() == ValueLogicalType::LargeInt
                && target.data_type() == &DataType::FixedSizeBinary(16)
                && match (id, source.data_type()) {
                    (Conversion::BooleanLargeInt, DataType::Boolean) => true,
                    (Conversion::Decimal128LargeInt, DataType::Decimal128(..))
                    | (Conversion::Decimal256LargeInt, DataType::Decimal256(..)) => {
                        target.nullable() || !decimal_to_largeint_can_overflow(source.data_type())
                    }
                    (Conversion::Float32LargeInt, DataType::Float32)
                    | (Conversion::Float64LargeInt, DataType::Float64) => target.nullable(),
                    _ => false,
                }
        }
        Conversion::LargeIntSigned => {
            source.logical_type() == ValueLogicalType::LargeInt
                && source.data_type() == &DataType::FixedSizeBinary(16)
                && signed(target)
                && target.nullable()
        }
        Conversion::LargeIntDecimal => {
            source.logical_type() == ValueLogicalType::LargeInt
                && source.data_type() == &DataType::FixedSizeBinary(16)
                && target.logical_type() == ValueLogicalType::Physical
                && largeint_decimal::DecimalRecipe::try_new(target.data_type())
                    .is_some_and(|recipe| target.nullable() || !recipe.can_overflow())
        }
        Conversion::LargeIntFloat => {
            source.logical_type() == ValueLogicalType::LargeInt
                && source.data_type() == &DataType::FixedSizeBinary(16)
                && target.logical_type() == ValueLogicalType::Physical
                && matches!(target.data_type(), DataType::Float32 | DataType::Float64)
        }
        Conversion::LargeIntText => {
            source.logical_type() == ValueLogicalType::LargeInt
                && source.data_type() == &DataType::FixedSizeBinary(16)
                && target.logical_type() == ValueLogicalType::Physical
                && target.data_type() == &DataType::Utf8
        }
        Conversion::TextJsonPath | Conversion::TryTextJsonPath => {
            crate::json_sql::is_text(source)
                && target.logical_type() == ValueLogicalType::JsonPath
                && (target.nullable() || (!source.nullable() && id == Conversion::TextJsonPath))
        }
        Conversion::TextLargeInt => {
            source.logical_type() == ValueLogicalType::Physical
                && matches!(source.data_type(), DataType::Utf8 | DataType::Utf8View)
                && target.logical_type() == ValueLogicalType::LargeInt
                && target.data_type() == &DataType::FixedSizeBinary(16)
                && target.nullable()
        }
        Conversion::OperatorDecimalFloat => operator_decimal_float_types(source, target).is_some(),
        Conversion::NullLift => {
            source.logical_type() == ValueLogicalType::Physical
                && source.data_type() == &DataType::Null
                && source.nullable()
                && target.nullable()
        }
        _ => false,
    }
}

pub fn operator_decimal_float_types(
    source: &FunctionValueType,
    target: &FunctionValueType,
) -> Option<(u8, u8, crate::cast::TrinoFloatWidth)> {
    if source.logical_type() != ValueLogicalType::Physical
        || target.logical_type() != ValueLogicalType::Physical
        || (source.nullable() && !target.nullable())
    {
        return None;
    }
    let DataType::Decimal128(precision, scale) = *source.data_type() else {
        return None;
    };
    if !(1..=38).contains(&precision) || !(0..=precision as i8).contains(&scale) {
        return None;
    }
    let width = match target.data_type() {
        DataType::Float32 => crate::cast::TrinoFloatWidth::F32,
        DataType::Float64 => crate::cast::TrinoFloatWidth::F64,
        _ => return None,
    };
    Some((precision, scale as u8, width))
}

fn relation_observed(
    id: Conversion,
    source: &FunctionValueType,
    target: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, FunctionBindingError> {
    work.step()?;
    if id == Conversion::TemporalWriteAssignment {
        return crate::value_conversion_kernel::temporal_assignment::matches(
            source,
            target,
            &mut || work.step().map_err(FunctionBindingError::from),
        );
    }
    if id == Conversion::ArrayCommon {
        return novarocks_scalar_types::array_common_coercion_types_valid_observed(
            source,
            target,
            || work.step().map_err(FunctionBindingError::from),
        );
    }
    if id != Conversion::OpaqueBinary {
        return Ok(relation(id, source, target));
    }
    Ok(
        typed::same_shape_pair(source, target, &mut || work.step().map_err(Into::into))?
            .is_some_and(|changed| changed),
    )
}

/// The sole unchanged computation for a validated SameShape/Keep operation.
/// This clones an existing Arc: no ArrayData, Field, array/header or buffer is
/// constructed. It grants no conversion capability; callers must establish
/// their own exact selected/source contract before selecting this operation.
pub fn share_same_structure_keep(array: &arrow_array::ArrayRef) -> arrow_array::ArrayRef {
    Arc::clone(array)
}

#[cfg(test)]
mod tests {
    mod largeint_datetime;
}
