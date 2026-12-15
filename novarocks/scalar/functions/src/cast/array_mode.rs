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

//! Explicit array conversion within the original prepared CAST recipe.
//! Only conversion-authored row Data enters this boundary's TRY policy.
use super::*;
use crate::{SelectedValues, Selection, opaque_memory::OpaqueRetainedCharge, selected_copy};
use arrow_array::{ArrayRef, LargeListArray, ListArray, new_empty_array, new_null_array};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use novarocks_scalar_types::{ArrayCastFailureMode, ValueKind};
use std::{alloc::Layout, sync::Arc};

fn recipe(
    source: &FunctionValueType,
    result: &FunctionValueType,
    body: CastBody,
    child: Option<Box<PreparedCastRecipe>>,
    policy: DecimalOverflowPolicy,
    allow: bool,
    mode: Option<ArrayCastFailureMode>,
) -> PreparedCastRecipe {
    PreparedCastRecipe {
        operation: CastOperation::Carrier,
        source: source.clone(),
        result: result.clone(),
        body,
        children: child.map_or(CastChildren::None, CastChildren::Array),
        trino_mode: None,
        decimal_overflow_policy: policy,
        allow_throw_exception: allow,
        array_failure_mode: mode,
    }
}

pub(super) fn prepare(
    source: &FunctionValueType,
    result: &FunctionValueType,
    policy: DecimalOverflowPolicy,
    allow: bool,
    mode: ArrayCastFailureMode,
    work: &mut CompileCheckpoints<'_>,
) -> Result<PreparedCastRecipe, CastPrepareError> {
    work.step()?;
    if !novarocks_scalar_types::array_cast_mode_types_valid_observed(source, result, mode, || {
        work.step()
    })? {
        return Err(CastPrepareError::TypeMismatch);
    }
    if source.data_type() == &DataType::Null {
        return Ok(recipe(
            source,
            result,
            CastBody::ArrayNull,
            None,
            policy,
            allow,
            Some(mode),
        ));
    }
    let from = source.child_at(0).ok_or(CastPrepareError::TypeMismatch)?;
    let to = result.child_at(0).ok_or(CastPrepareError::TypeMismatch)?;
    let child = prepare_element(&from, &to, policy, allow, work)?;
    work.flush()?;
    Ok(recipe(
        source,
        result,
        CastBody::ExplicitArray,
        Some(Box::new(child)),
        policy,
        allow,
        Some(mode),
    ))
}

/// The caller freezes this context as a real common-coercion overload. It
/// cannot acquire explicit JSON/text or numeric narrowing CAST capabilities.
pub(super) fn prepare_common(
    source: &FunctionValueType,
    result: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<PreparedCastRecipe, CastPrepareError> {
    work.step()?;
    if !novarocks_scalar_types::array_common_coercion_types_valid_observed(source, result, || {
        work.step()
    })? {
        return Err(CastPrepareError::TypeMismatch);
    }
    let policy = DecimalOverflowPolicy::ReportError;
    if source.data_type() == &DataType::Null {
        if result.data_type() == &DataType::Null {
            // UNKNOWN identity stays with the original constructor. The
            // selected scalar result author has no NULL-only cast profile.
            return Err(CastPrepareError::Unsupported);
        }
        return Ok(recipe(
            source,
            result,
            CastBody::ArrayNull,
            None,
            policy,
            false,
            None,
        ));
    }
    if matches!(
        source.data_type(),
        DataType::List(_) | DataType::LargeList(_)
    ) && source
        .same_physical_binding_ignoring_root_nullability_observed(result, || work.step())?
    {
        // This is the original complete List identity, including UNKNOWN
        // children. No generic scalar NULL-to-NULL recipe is required.
        return Ok(recipe(
            source,
            result,
            CastBody::Identity,
            None,
            policy,
            false,
            None,
        ));
    }
    if matches!(
        (source.data_type(), result.data_type()),
        (
            DataType::List(_) | DataType::LargeList(_),
            DataType::List(_) | DataType::LargeList(_)
        )
    ) {
        let from = source.child_at(0).ok_or(CastPrepareError::TypeMismatch)?;
        let to = result.child_at(0).ok_or(CastPrepareError::TypeMismatch)?;
        let child = if from.data_type() == &DataType::Null && to.data_type() == &DataType::Null {
            // A list-width conversion may leave its UNKNOWN element unchanged.
            recipe(&from, &to, CastBody::ArrayNull, None, policy, false, None)
        } else {
            prepare_common(&from, &to, work)?
        };
        work.flush()?;
        return Ok(recipe(
            source,
            result,
            CastBody::ExplicitArray,
            Some(Box::new(child)),
            policy,
            false,
            Some(ArrayCastFailureMode::ReportError),
        ));
    }
    if result.logical_type() == ValueLogicalType::Number
        || f3_array::same_byte_layout_family(source.data_type(), result.data_type())
        || matches!(
            (source.value_type().kind(), result.value_type().kind()),
            (ValueKind::Map { .. }, ValueKind::Map { .. })
                | (ValueKind::Struct(_), ValueKind::Struct(_))
        )
    {
        return super::trino::prepare_value(source, result, TrinoCastMode::Implicit, work);
    }
    if source.logical_type() == ValueLogicalType::Physical
        && result.logical_type() == ValueLogicalType::Physical
        && let Some(leaf) =
            super::trino_array_leaf::common_profile(source.data_type(), result.data_type())
    {
        return Ok(recipe(
            source,
            result,
            CastBody::ArrayLeaf(leaf),
            None,
            policy,
            false,
            None,
        ));
    }
    let body = if let Some(widening) =
        crate::value_conversion_temporal::LosslessTemporalWiden::bind(source, result)
    {
        if source.data_type() == result.data_type() {
            CastBody::Identity
        } else {
            CastBody::TemporalWiden(widening)
        }
    } else if source.data_type() == result.data_type()
        && source
            .same_value_domain_observed::<KernelFailure>(result, || {
                work.step().map_err(crate::kernel_control::compile_failure)
            })
            .map_err(CastPrepareError::Kernel)?
    {
        CastBody::Identity
    } else {
        return Err(CastPrepareError::Unsupported);
    };
    Ok(recipe(source, result, body, None, policy, false, None))
}

fn prepare_element(
    source: &FunctionValueType,
    result: &FunctionValueType,
    policy: DecimalOverflowPolicy,
    allow: bool,
    work: &mut CompileCheckpoints<'_>,
) -> Result<PreparedCastRecipe, CastPrepareError> {
    work.step()?;
    if source.nullable() && !result.nullable() {
        return Err(CastPrepareError::TypeMismatch);
    }
    if source.logical_type() == ValueLogicalType::Physical && source.data_type() == &DataType::Null
    {
        if !result.nullable() {
            return Err(CastPrepareError::TypeMismatch);
        }
        return Ok(recipe(
            source,
            result,
            CastBody::ArrayNull,
            None,
            policy,
            allow,
            None,
        ));
    }
    if matches!(
        (source.data_type(), result.data_type()),
        (DataType::List(_), DataType::List(_))
    ) {
        return prepare(
            source,
            result,
            policy,
            allow,
            ArrayCastFailureMode::ReportError,
            work,
        );
    }
    if source.data_type() == result.data_type()
        && source
            .same_value_domain_observed::<KernelFailure>(result, || {
                work.step().map_err(crate::kernel_control::compile_failure)
            })
            .map_err(CastPrepareError::Kernel)?
    {
        return Ok(recipe(
            source,
            result,
            CastBody::Identity,
            None,
            policy,
            allow,
            None,
        ));
    }
    if let Some(operation) = super::json_mode::bind(source, result, work)? {
        return Ok(recipe(
            source,
            result,
            CastBody::JsonValue(operation),
            None,
            policy,
            allow,
            None,
        ));
    }
    if source.logical_type() != ValueLogicalType::Physical
        || result.logical_type() != ValueLogicalType::Physical
    {
        return Err(CastPrepareError::Unsupported);
    }
    // Reuse the original signed decimal text author, including BIGINT MIN.
    if result.data_type() == &DataType::Utf8
        && let Some(width) = SignedWidth::from_type(source.data_type())
    {
        return Ok(recipe(
            source,
            result,
            CastBody::Text {
                source: Source::Signed(width),
            },
            None,
            policy,
            allow,
            None,
        ));
    }
    if source.data_type() == &DataType::Utf8 && result.data_type() == &DataType::Date32 {
        return Ok(recipe(
            source,
            result,
            CastBody::ArrayDateText,
            None,
            policy,
            allow,
            None,
        ));
    }
    if source.data_type() == &DataType::Utf8 && result.data_type() == &DataType::Int32 {
        return Ok(recipe(
            source,
            result,
            CastBody::ArrayText,
            None,
            policy,
            allow,
            None,
        ));
    }
    let leaf = trino_array_leaf::profile(source.data_type(), result.data_type())
        .ok_or(CastPrepareError::Unsupported)?;
    Ok(recipe(
        source,
        result,
        CastBody::ArrayLeaf(leaf),
        None,
        policy,
        allow,
        None,
    ))
}

pub(super) fn reserve<T>(
    len: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Vec<T>, KernelFailure> {
    Layout::array::<T>(len).map_err(|_| KernelFailure::ResourceExhausted)?;
    work.flush()?;
    let mut values = Vec::new();
    values
        .try_reserve_exact(len)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    work.flush()?;
    Ok(values)
}

pub(super) fn evaluate<'a>(
    recipe: &PreparedCastRecipe,
    argument: EvaluatedArgument<'_>,
    selection: Selection<'a>,
    inherited: &[RowDataError],
    control: &dyn KernelEvaluationControl,
    allocator: Option<&Arc<dyn crate::AggregateStateAllocator>>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    control.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(control);
    let outcome = (|| {
        match argument {
            EvaluatedArgument::SelectedColumn(values) => {
                if !values
                    .selection()
                    .same_rows_observed(selection, || work.step())?
                    || values.values().len() != selection.len()
                    || !std::ptr::eq(inherited, values.errors())
                {
                    return Err(invalid(
                        "array CAST requires its exact selected address and inherited journal",
                    ));
                }
            }
            _ => {
                if !inherited.is_empty() {
                    return Err(invalid("array CAST has a foreign inherited journal"));
                }
                argument.validate_shape_observed::<KernelFailure>(selection, || work.step())?;
            }
        }
        if let Some(value) = argument.constant_value()
            && !value
                .value_type()
                .fits_value_type_observed(&recipe.source, || work.step())?
        {
            return Err(invalid(
                "array CAST constant differs from its frozen complete type",
            ));
        }
        if !novarocks_scalar_types::arrow_data_types_exact_observed::<KernelFailure>(
            argument.array().data_type(),
            recipe.source.data_type(),
            || work.step(),
        )? {
            return Err(invalid(
                "array CAST input differs from its frozen Field metadata",
            ));
        }
        if let CastBody::TemporalWiden(widening) = recipe.body {
            let values = widening.evaluate(
                argument,
                selection,
                recipe.source.nullable(),
                inherited,
                &mut work,
            )?;
            let mut errors = reserve(inherited.len(), &mut work)?;
            for error in inherited {
                work.step()?;
                errors.push(error.clone());
            }
            return SelectedValues::try_new_observed(
                selection,
                recipe.result.data_type(),
                values,
                errors.into_boxed_slice(),
                || work.step(),
            );
        }
        match recipe.source.data_type() {
            DataType::List(_) if !argument.array().as_any().is::<ListArray>() => {
                return Err(invalid("array CAST has a foreign concrete List carrier"));
            }
            DataType::LargeList(_) if !argument.array().as_any().is::<LargeListArray>() => {
                return Err(invalid(
                    "array CAST has a foreign concrete LargeList carrier",
                ));
            }
            DataType::Null if !argument.array().as_any().is::<arrow_array::NullArray>() => {
                return Err(invalid("array CAST has a foreign concrete unknown carrier"));
            }
            _ => {}
        }
        if recipe.body == CastBody::ArrayNull {
            if recipe.source.data_type() != &DataType::Null || !recipe.result.nullable() {
                return Err(invalid(
                    "unknown CAST has a stale source or result declaration",
                ));
            }
            if !recipe.source.nullable() && inherited.len() < selection.len() {
                return Err(invalid(
                    "non-null array CAST input contains a selected NULL",
                ));
            }
            let data_type = recipe.result.data_type();
            selected_copy::preflight_null_extent(data_type, selection.len(), &mut work)
                .map_err(selected_copy::CopyError::into_kernel)?;
            let mut errors = reserve::<RowDataError>(inherited.len(), &mut work)?;
            for error in inherited {
                work.step()?;
                errors.push(error.clone());
            }
            work.flush()?;
            let values = new_null_array(data_type, selection.len());
            work.flush()?;
            return SelectedValues::try_new_observed(
                selection,
                data_type,
                values,
                errors.into_boxed_slice(),
                || work.step(),
            );
        }
        selected_copy::guarded_result_extent(recipe.result.data_type(), selection.len())
            .map_err(|e| e.into_kernel())?;
        super::layout::preflight_nested(recipe, argument, selection, inherited, &mut work)?;
        // Staged JSON leaf payloads remain alive while their final Arrow
        // buffers are copied and adopted. Retire the staging charge last.
        let mut json_staging = if matches!(
            recipe.body,
            CastBody::JsonStructure | CastBody::Variant(super::variant_mode::Operation::Structure)
        ) && !selection.is_empty()
        {
            let host = allocator
                .ok_or_else(|| invalid("CAST requires its original expression allocation scope"))?;
            Some(OpaqueRetainedCharge::try_new(Arc::clone(host))?)
        } else {
            None
        };
        let mut arrays = reserve::<ArrayRef>(selection.len(), &mut work)?;
        let mut errors = reserve::<RowDataError>(selection.len(), &mut work)?;
        let mut choices = reserve::<(usize, usize)>(selection.len(), &mut work)?;
        let mut journal = inherited.iter().peekable();
        for (ordinal, logical_row) in selection.iter().enumerate() {
            work.step()?;
            let output = if journal
                .peek()
                .is_some_and(|error| error.selected_ordinal() == ordinal)
            {
                work.flush()?;
                errors.push(journal.next().expect("checked original journal").clone());
                new_null_array(recipe.result.data_type(), 1)
            } else {
                let row = argument.value_row(ordinal, logical_row);
                if row >= argument.array().len() {
                    return Err(invalid("array CAST address exceeds its carrier"));
                }
                if logical_is_null(argument.array().as_ref(), row, 1, &mut work)? {
                    if !recipe.source.nullable() {
                        return Err(invalid(
                            "non-null array CAST input contains a selected NULL",
                        ));
                    }
                    work.flush()?;
                    new_null_array(recipe.result.data_type(), 1)
                } else if recipe.body == CastBody::Identity {
                    work.flush()?;
                    argument.array().slice(row, 1)
                } else if matches!(
                    recipe.body,
                    CastBody::ExplicitMap
                        | CastBody::ExplicitRow { .. }
                        | CastBody::JsonStructure
                        | CastBody::Variant(super::variant_mode::Operation::Structure)
                ) {
                    let converted = if recipe.body == CastBody::JsonStructure {
                        super::array_json::structure::evaluate_row(
                            recipe,
                            argument.array(),
                            row,
                            ordinal,
                            json_staging
                                .as_mut()
                                .expect("selected JSON structure CAST has staging custody"),
                            allocator.expect("selected JSON structure CAST has its original host"),
                            &mut work,
                        )
                    } else if recipe.body
                        == CastBody::Variant(super::variant_mode::Operation::Structure)
                    {
                        super::variant_mode::evaluate_structure_row(
                            recipe,
                            argument.array(),
                            row,
                            ordinal,
                            json_staging.as_mut().expect("Variant structure staging"),
                            allocator.expect("Variant structure allocation scope"),
                            &mut work,
                        )
                    } else {
                        let evaluate_row = match recipe.body {
                            CastBody::ExplicitMap => super::map_mode::evaluate_row,
                            CastBody::ExplicitRow { .. } => super::row_mode::evaluate_row,
                            _ => unreachable!("validated structured CAST body"),
                        };
                        evaluate_row(
                            recipe,
                            argument.array(),
                            row,
                            ordinal,
                            control,
                            allocator,
                            &mut work,
                        )
                    };
                    match converted? {
                        Ok(value) => value,
                        Err(error) => {
                            if recipe.array_failure_mode != Some(ArrayCastFailureMode::OutputNull) {
                                errors.push(error);
                            }
                            new_null_array(recipe.result.data_type(), 1)
                        }
                    }
                } else {
                    work.flush()?;
                    let input = argument.array().as_any();
                    let values = if let Some(list) = input.downcast_ref::<ListArray>() {
                        list.value(row)
                    } else if let Some(list) = input.downcast_ref::<LargeListArray>() {
                        list.value(row)
                    } else {
                        return Err(invalid("array CAST has a foreign concrete list carrier"));
                    };
                    check_list_length(recipe.result.data_type(), values.len())?;
                    let CastChildren::Array(child) = &recipe.children else {
                        return Err(internal("array CAST lost its prepared child"));
                    };
                    work.flush()?;
                    let converted = child.evaluate_selected_scoped(
                        EvaluatedArgument::Column(&values),
                        Selection::all(values.len()),
                        &[],
                        control,
                        allocator,
                    )?;
                    work.flush()?;
                    if let Some(error) = converted.errors().first() {
                        if recipe.array_failure_mode != Some(ArrayCastFailureMode::OutputNull) {
                            errors.push(error.with_selected_ordinal(ordinal));
                        }
                        new_null_array(recipe.result.data_type(), 1)
                    } else {
                        work.flush()?;
                        assemble_list(recipe.result.data_type(), converted.values())?
                    }
                }
            };
            work.flush()?;
            arrays.push(output);
            choices.push((ordinal, 0));
        }
        if journal.next().is_some() {
            return Err(invalid("array CAST journal exceeds its selected domain"));
        }
        let out = if arrays.is_empty() {
            work.flush()?;
            new_empty_array(recipe.result.data_type())
        } else if recipe.requires_hosted_value_conversion()
            || (allocator.is_some() && recipe.projects_layout())
        {
            let host = allocator
                .ok_or_else(|| invalid("CAST requires its original expression allocation scope"))?;
            collect_hosted_cast(&arrays, host, &mut work)?
        } else {
            selected_copy::preflight_guarded_interleave(
                recipe.result.data_type(),
                &arrays,
                &choices,
                |boundary| if boundary { work.flush() } else { work.step() },
            )
            .map_err(|e| e.into_kernel())?;
            let mut sources = reserve::<&dyn Array>(arrays.len(), &mut work)?;
            for array in &arrays {
                work.step()?;
                sources.push(array.as_ref());
            }
            work.flush()?;
            arrow_select::interleave::interleave(&sources, &choices).map_err(|cause| {
                crate::control_values::AssemblyFailure::arrow("array CAST assembly", cause)
                    .into_kernel()
            })?
        };
        work.flush()?;
        SelectedValues::try_new_observed(
            selection,
            recipe.result.data_type(),
            out,
            errors.into_boxed_slice(),
            || work.step(),
        )
    })();
    work.finish_result(outcome)
}

fn check_list_length(target: &DataType, length: usize) -> Result<(), KernelFailure> {
    match target {
        DataType::List(_) => {
            crate::aggregate_scalar::checked_list_output_offset(0, length).map(|_| ())
        }
        DataType::LargeList(_) => {
            selected_copy::checked_large_list_output_offset(0, length).map(|_| ())
        }
        _ => Err(internal("array CAST lost its frozen list target")),
    }
}

fn assemble_list(target: &DataType, values: &ArrayRef) -> Result<ArrayRef, KernelFailure> {
    let failure = |cause| {
        crate::control_values::AssemblyFailure::arrow("array CAST child assembly", cause)
            .into_kernel()
    };
    match target {
        DataType::List(field) => {
            let count = crate::aggregate_scalar::checked_list_output_offset(0, values.len())?;
            Ok(Arc::new(
                ListArray::try_new(
                    Arc::clone(field),
                    OffsetBuffer::new(ScalarBuffer::from(vec![0, count])),
                    Arc::clone(values),
                    None,
                )
                .map_err(failure)?,
            ))
        }
        DataType::LargeList(field) => {
            let count = selected_copy::checked_large_list_output_offset(0, values.len())?;
            Ok(Arc::new(
                LargeListArray::try_new(
                    Arc::clone(field),
                    OffsetBuffer::new(ScalarBuffer::from(vec![0, count])),
                    Arc::clone(values),
                    None,
                )
                .map_err(failure)?,
            ))
        }
        _ => Err(internal("array CAST lost its frozen list target")),
    }
}

fn collect_hosted_cast(
    arrays: &[ArrayRef],
    host: &Arc<dyn crate::AggregateStateAllocator>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    use crate::aggregate_host_allocator::HostAggregateAllocator;
    use crate::opaque_memory::OpaqueRetainedCharge;
    use crate::selected_copy::ExtendSegment;

    work.flush()?;
    let allocator = HostAggregateAllocator::try_new(Arc::clone(host))?;
    let charge = OpaqueRetainedCharge::try_new(Arc::clone(host))?;
    let _reservation = charge.reserve_operation(
        arrays
            .len()
            .checked_mul(size_of::<ExtendSegment>())
            .ok_or(KernelFailure::ResourceExhausted)?,
    )?;
    let mut segments = reserve::<ExtendSegment>(arrays.len(), work)?;
    for (source, array) in arrays.iter().enumerate() {
        work.step()?;
        if array.len() != 1 {
            return Err(internal(
                "CAST container output lost its selected parent row",
            ));
        }
        segments.push(ExtendSegment {
            source,
            start: 0,
            len: 1,
            repeats: 1,
            nulls: 0,
        });
    }
    selected_copy::array_from_segments_in(arrays, &segments, arrays.len(), host, &allocator, work)
}

#[derive(Debug)]
struct ConversionFailure(trino_array_leaf::LeafError);
impl fmt::Display for ConversionFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self.0 {
            trino_array_leaf::LeafError::InvalidCastArgument => "Invalid cast argument",
            trino_array_leaf::LeafError::NumericOutOfRange => {
                "Cast value is outside the target numeric range"
            }
            trino_array_leaf::LeafError::TypeMismatch => "Cast input differs from its frozen type",
        })
    }
}
impl Error for ConversionFailure {}
impl novarocks_failure_types::FailureProjection for ConversionFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact};
        use novarocks_function_types::kernel_failure::{
            INVALID_CAST_ARGUMENT, NUMERIC_OUT_OF_RANGE,
        };
        FailureFact::new(
            FailureClass::Data,
            match self.0 {
                trino_array_leaf::LeafError::InvalidCastArgument => INVALID_CAST_ARGUMENT,
                trino_array_leaf::LeafError::NumericOutOfRange => NUMERIC_OUT_OF_RANGE,
                trino_array_leaf::LeafError::TypeMismatch => {
                    unreachable!("contract failure stays on the outer channel")
                }
            },
        )
    }
}

pub(super) fn evaluate_leaf(
    recipe: &PreparedCastRecipe,
    leaf: trino_array_leaf::Leaf,
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    logical_row: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<CastRowResult, KernelFailure> {
    use trino_array_leaf::{Input, LeafError, Value};
    let row =
        recipe.checked_row_with_shape(
            argument,
            ordinal,
            logical_row,
            work,
            |array| match recipe.source.data_type() {
                DataType::Int8 => array.as_any().is::<Int8Array>(),
                DataType::Int16 => array.as_any().is::<Int16Array>(),
                DataType::Int32 => array.as_any().is::<Int32Array>(),
                DataType::Int64 => array.as_any().is::<Int64Array>(),
                DataType::Float32 => array.as_any().is::<Float32Array>(),
                DataType::Float64 => array.as_any().is::<Float64Array>(),
                DataType::Decimal128(..) => array.as_any().is::<Decimal128Array>(),
                _ => false,
            },
        )?;
    if logical_is_null(argument.array().as_ref(), row, 1, work)? {
        return if recipe.source.nullable() {
            Ok(CastRowResult::Null)
        } else {
            Err(invalid("non-null array CAST leaf contains a selected NULL"))
        };
    }
    let value = match recipe.source.data_type() {
        DataType::Int8 => Input::Signed {
            width: trino_array_leaf::SignedWidth::I8,
            value: i64::from(
                argument
                    .array()
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .expect("checked carrier")
                    .value(row),
            ),
        },
        DataType::Int16 => Input::Signed {
            width: trino_array_leaf::SignedWidth::I16,
            value: i64::from(
                argument
                    .array()
                    .as_any()
                    .downcast_ref::<Int16Array>()
                    .expect("checked carrier")
                    .value(row),
            ),
        },
        DataType::Int32 => {
            let value = argument
                .array()
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("checked carrier")
                .value(row);
            if matches!(leaf, trino_array_leaf::Leaf::Int32ToInt64) {
                Input::Int32(value)
            } else {
                Input::Signed {
                    width: trino_array_leaf::SignedWidth::I32,
                    value: i64::from(value),
                }
            }
        }
        DataType::Int64 => Input::Signed {
            width: trino_array_leaf::SignedWidth::I64,
            value: argument
                .array()
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("checked carrier")
                .value(row),
        },
        DataType::Float32 => Input::Float32(
            argument
                .array()
                .as_any()
                .downcast_ref::<Float32Array>()
                .expect("checked carrier")
                .value(row),
        ),
        DataType::Float64 => Input::Float64(
            argument
                .array()
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("checked carrier")
                .value(row),
        ),
        DataType::Decimal128(..) => Input::Decimal128(
            argument
                .array()
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("checked carrier")
                .value(row),
        ),
        _ => return Err(invalid("array CAST leaf has a foreign frozen carrier")),
    };
    work.step()?;
    Ok(match leaf.convert(value) {
        Ok(Value::Int64(value)) => CastRowResult::Signed(value),
        Ok(Value::Decimal128(value)) => CastRowResult::Decimal128(value),
        Ok(Value::Float64(value)) => CastRowResult::Float64(value),
        Ok(Value::Float32(value)) => CastRowResult::Float32(value),
        Err(LeafError::TypeMismatch) => {
            return Err(invalid("array CAST leaf differs from its frozen input"));
        }
        Err(cause) => {
            work.flush()?;
            CastRowResult::RowError(RowDataError::from_domain(
                ordinal,
                ConversionFailure(cause),
            )?)
        }
    })
}
