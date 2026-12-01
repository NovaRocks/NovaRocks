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

//! Fold policy for input carriers, prepared calls and one-row results.

use super::evaluation::is_fold_output_extent;
use crate::compiler::SqlCompileError;
use arrow::array::{
    ArrayRef, ByteView, Decimal128Array, Decimal256Array, MAX_INLINE_VIEW_LEN, StringViewArray,
};
use arrow::datatypes::{DataType, Decimal128Type, Decimal256Type, DecimalType, Field};
use novarocks_expression::CompiledExprSet;
use novarocks_failure_contract::SharedFailureCause;
use novarocks_functions::opaque_memory::OpaqueRetainedCharge;
use novarocks_functions::{
    AggregateStateAllocator, ConstantCreationFailure, ConstantPool, ConstantValidation,
    ConstantValue, KernelDiagnostic, KernelFailure, PreparedNullIfEquality, PreparedPureKernel,
    validate_function_value_type_observed,
};
use novarocks_type_contract::{
    ArgumentControl, CompileCheckpoints, CompilePhase, FunctionInstanceState, FunctionValueType,
    PureCompileControl, ValueKind, ValueLogicalType, ValueTypeRef, ValueTypeStorageHold,
    ValueTypeStorageLifetime, arrow_data_types_exact_observed, owned_resources::layout::arc_layout,
};
use std::{
    alloc::Layout,
    sync::{Arc, Mutex},
};

fn invalid_program(message: &str) -> SqlCompileError {
    SqlCompileError::CompilationSource(SharedFailureCause::new(KernelFailure::InvalidProgram(
        KernelDiagnostic::new(message),
    )))
}

/// Root LARGEINT and a funded path's root JSON may be nominal.
pub(super) fn fold_value_type_supported(
    value_type: &FunctionValueType,
    allow_path_json: bool,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, SqlCompileError> {
    work.step()?;
    value_type
        .logical_type()
        .validate_carrier(value_type.data_type())
        .map_err(|cause| SqlCompileError::CompilationSource(SharedFailureCause::new(cause)))?;
    validate_function_value_type_observed(value_type, work).map_err(|cause| match cause {
        KernelFailure::CompileControl(control) => control.into(),
        cause => SqlCompileError::CompilationSource(SharedFailureCause::new(cause)),
    })?;
    value_kind_supported(value_type.value_type(), true, allow_path_json, work)
}

fn value_kind_supported(
    value: &ValueTypeRef,
    root: bool,
    allow_path_json: bool,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, SqlCompileError> {
    work.step()?;
    let mut allowed = match value.kind() {
        ValueKind::Nominal(ValueLogicalType::LargeInt) => root,
        ValueKind::Nominal(ValueLogicalType::Json) => root && allow_path_json,
        ValueKind::Nominal(_) | ValueKind::Scalar(DataType::FixedSizeBinary(_)) => false,
        _ => true,
    };
    for ordinal in 0..value.child_count() {
        work.step()?;
        let child = value
            .child_type_at(ordinal)
            .expect("immutable value node exposes every declared child");
        allowed &= value_kind_supported(child, false, false, work)?;
    }
    Ok(allowed)
}

/// Check every prepared call, including calls added by scalar coercion.
pub(super) fn compiled_unit_can_fold(
    compiled: &CompiledExprSet,
    allow_path: bool,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, SqlCompileError> {
    for call in compiled.calls().values() {
        work.step()?;
        match call.prepared() {
            PreparedPureKernel::Scalar(kernel)
                if kernel.instance_inline_allocation_bytes() == 0 => {}
            PreparedPureKernel::ControlIntrinsic(_) => {}
            PreparedPureKernel::Membership(prepared)
                if !prepared.comparison().requires_comparison_allocator() => {}
            PreparedPureKernel::NullIf(recipe) => {
                if let PreparedNullIfEquality::Composite(recipe) = recipe.equality()
                    && recipe.requires_allocator()
                {
                    return Ok(false);
                }
            }
            // The optional optimizer has no original evaluation allocator.
            // Ordered calls with known NULL are simplified before this step.
            PreparedPureKernel::OrderedRegexp(_) => return Ok(false),
            _ => return Ok(false),
        }
        let effects = call.call_contract().effects();
        if effects.value_stability.is_volatile()
            || effects.instance_state != FunctionInstanceState::None
            || !effects.observable_effects.is_empty()
        {
            return Ok(false);
        }
        match effects.argument_control {
            ArgumentControl::Eager
            | ArgumentControl::If
            | ArgumentControl::Coalesce
            | ArgumentControl::NullIf
            | ArgumentControl::Try
            | ArgumentControl::OrderedNull
            | ArgumentControl::NoArguments
            | ArgumentControl::CandidateGroup => {}
            ArgumentControl::JsonPath if allow_path => {}
            ArgumentControl::TemporalSource(_) | ArgumentControl::JsonPath => return Ok(false),
            _ => return Err(invalid_program("unsupported frozen constant call control")),
        }
    }
    // Guarded primitives can use the execution allocator without an opaque
    // scalar instance. Optional folding has no equivalent grant.
    Ok(!compiled
        .recipes()
        .requires_guarded_comparison_allocator(work)?)
}

/// Admit the evaluated value using the arena declaration. Lowering can widen
/// the root's nullability, so the compiled root cannot grant result admission.
pub(super) fn admit_result(
    output: ArrayRef,
    arena_type: &FunctionValueType,
    policy: ConstantValidation,
    control: &dyn PureCompileControl,
    path_allocator: Option<Arc<dyn AggregateStateAllocator>>,
) -> Result<Option<ConstantValue>, SqlCompileError> {
    let phase = CompilePhase::FunctionSpecialization;
    let mut work = CompileCheckpoints::try_new(control, phase)?;
    let result = (|| {
        if output.len() != 1 {
            return Err(invalid_program(&format!(
                "constant folding produced {} rows, expected exactly 1",
                output.len()
            )));
        }
        if !arrow_data_types_exact_observed::<novarocks_functions::ConstantError>(
            output.data_type(),
            arena_type.data_type(),
            || {
                work.step()
                    .map_err(novarocks_functions::ConstantError::from)
            },
        )? {
            return Err(invalid_program(
                "constant folding output differs from its frozen carrier",
            ));
        }
        if output.is_null(0) && !arena_type.nullable() {
            return Ok(None);
        }
        if !utf8_output_fits(&output, &mut work)? {
            return Ok(None);
        }
        work.flush()?;
        let fits = decimal_output_fits(&output)?;
        work.flush()?;
        if !fits {
            return Ok(None);
        }
        if let Some(allocator) = path_allocator {
            return admit_path_result(&output, arena_type, policy, allocator, &mut work);
        }
        let field = Arc::new(Field::new(
            "literal",
            arena_type.data_type().clone(),
            arena_type.nullable(),
        ));
        let data = output.to_data();
        work.flush()?;
        let pool =
            match ConstantPool::try_new(field, arena_type.clone(), data, policy, phase, control) {
                Ok(pool) => pool,
                Err(error)
                    if error.is_local_allocation_failure() || is_fold_output_extent(&error) =>
                {
                    return Ok(None);
                }
                Err(error) => return Err(error.into()),
            };
        work.step()?;
        Ok(Some(pool.value(0)?))
    })();
    work.finish_result(result, SqlCompileError::from)
}

struct FoldPathResultStorage(Mutex<OpaqueRetainedCharge>);
impl ValueTypeStorageHold for FoldPathResultStorage {}

fn grow_retained(charge: &mut OpaqueRetainedCharge, bytes: usize) -> Result<(), KernelFailure> {
    let total = charge
        .bytes()
        .checked_add(bytes)
        .ok_or(KernelFailure::ResourceExhausted)?;
    let mut reservation = charge.reserve_operation(bytes)?;
    charge.reconcile_under_reservation(total, &mut reservation)
}

fn admit_path_result(
    output: &ArrayRef,
    target: &FunctionValueType,
    policy: ConstantValidation,
    allocator: Arc<dyn AggregateStateAllocator>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<ConstantValue>, SqlCompileError> {
    use ConstantCreationFailure::{Constant, Creator};
    const NAME: &str = "literal";
    let header = |layout| {
        arc_layout(layout)
            .map(|layout| layout.size())
            .map_err(KernelFailure::from_domain)
    };
    let field_bytes = header(Layout::new::<Field>()).map_err(super::evaluation::kernel_error)?;
    let storage_bytes =
        header(Layout::new::<FoldPathResultStorage>()).map_err(super::evaluation::kernel_error)?;
    let metadata = novarocks_functions::source_metadata_bytes_observed::<KernelFailure>(
        output.as_ref(),
        &mut |boundary| {
            if boundary { work.flush() } else { work.step() }.map_err(KernelFailure::CompileControl)
        },
    )
    .map_err(super::evaluation::kernel_error)?;
    let bytes = [storage_bytes, field_bytes, NAME.len(), metadata]
        .into_iter()
        .try_fold(0usize, usize::checked_add)
        .ok_or_else(|| super::evaluation::kernel_error(KernelFailure::ResourceExhausted))?;
    let mut charge =
        OpaqueRetainedCharge::try_new(allocator).map_err(super::evaluation::kernel_error)?;
    work.flush()?;
    grow_retained(&mut charge, bytes).map_err(super::evaluation::kernel_error)?;
    let storage = Arc::new(FoldPathResultStorage(Mutex::new(charge)));
    let lifetime =
        ValueTypeStorageLifetime::held(Arc::clone(&storage) as Arc<dyn ValueTypeStorageHold>);
    let field = Arc::new(Field::new(
        NAME,
        target.data_type().clone(),
        target.nullable(),
    ));
    let data = output.to_data();
    let mut pool_bytes = 0usize;
    work.flush()?;
    let pool = ConstantPool::try_new_owned_observed_in(
        field,
        target.clone(),
        data,
        policy,
        lifetime,
        &mut |facts| {
            let next = facts.allocation_request_bytes_upper_bound;
            let delta = next
                .checked_sub(pool_bytes)
                .ok_or(KernelFailure::InvalidProgram(KernelDiagnostic::new(
                    "constant fold output construction regressed its byte count",
                )))?;
            if delta != 0 {
                let mut charge = storage.0.lock().expect("constant fold output storage lock");
                grow_retained(&mut charge, delta)?;
                pool_bytes = next;
            }
            Ok(())
        },
        work,
    );
    let pool = match pool {
        Ok(pool) => pool,
        Err(Constant(error))
            if error.is_local_allocation_failure() || is_fold_output_extent(&error) =>
        {
            return Ok(None);
        }
        Err(Constant(error)) => return Err(error.into()),
        Err(Creator(error)) => return Err(super::evaluation::kernel_error(error)),
        Err(ConstantCreationFailure::Resource(error)) => {
            return Err(super::evaluation::kernel_error(KernelFailure::from_domain(
                error,
            )));
        }
        Err(ConstantCreationFailure::SourceMetadata(error)) => {
            return Err(SqlCompileError::CompilationSource(SharedFailureCause::new(
                error,
            )));
        }
    };
    work.step()?;
    Ok(Some(pool.value(0)?))
}

// Inspect the bytes without constructing a &str from malformed UTF8. Bad
// bytes decline folding, while an invalid carrier layout remains fatal.
fn utf8_output_fits(
    output: &ArrayRef,
    work: &mut CompileCheckpoints<'_>,
) -> Result<bool, SqlCompileError> {
    if output.is_null(0) {
        return Ok(true);
    }
    macro_rules! inspect {
        ($array:ty) => {{
            let array = output
                .as_any()
                .downcast_ref::<$array>()
                .ok_or_else(|| invalid_program("invalid UTF8 output class"))?;
            let offsets = array.value_offsets();
            let start = usize::try_from(offsets[0])
                .map_err(|_| invalid_program("invalid UTF8 output offset"))?;
            let end = usize::try_from(offsets[1])
                .map_err(|_| invalid_program("invalid UTF8 output offset"))?;
            let bytes = array
                .value_data()
                .get(start..end)
                .ok_or_else(|| invalid_program("invalid UTF8 output range"))?;
            bytes
        }};
    }
    let inline;
    let bytes = match output.data_type() {
        DataType::Utf8 => inspect!(arrow::array::StringArray),
        DataType::LargeUtf8 => inspect!(arrow::array::LargeStringArray),
        DataType::Utf8View => {
            let array = output
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| invalid_program("invalid UTF8 view output class"))?;
            let raw = array.views()[0];
            let view = ByteView::from(raw);
            if view.length <= MAX_INLINE_VIEW_LEN {
                inline = raw.to_le_bytes();
                &inline[std::mem::size_of::<u32>()..][..view.length as usize]
            } else {
                let start = view.offset as usize;
                let end = start
                    .checked_add(view.length as usize)
                    .ok_or_else(|| invalid_program("invalid UTF8 view output range"))?;
                array
                    .data_buffers()
                    .get(view.buffer_index as usize)
                    .and_then(|buffer| buffer.get(start..end))
                    .ok_or_else(|| invalid_program("invalid UTF8 view output range"))?
            }
        }
        _ => return Ok(true),
    };
    // Account real bounded visits before the opaque UTF8 validator.
    for byte in bytes {
        std::hint::black_box(byte);
        work.step()?;
    }
    work.flush()?;
    let valid = std::str::from_utf8(bytes).is_ok();
    work.flush()?;
    Ok(valid)
}

fn decimal_output_fits(output: &ArrayRef) -> Result<bool, SqlCompileError> {
    if output.is_null(0) {
        return Ok(true);
    }
    match output.data_type() {
        DataType::Decimal128(precision, _) => {
            let array = output
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .ok_or_else(|| {
                    invalid_program("constant folding has an invalid Decimal128 result class")
                })?;
            Ok(Decimal128Type::is_valid_decimal_precision(
                array.value(0),
                *precision,
            ))
        }
        DataType::Decimal256(precision, _) => {
            let array = output
                .as_any()
                .downcast_ref::<Decimal256Array>()
                .ok_or_else(|| {
                    invalid_program("constant folding has an invalid Decimal256 result class")
                })?;
            Ok(Decimal256Type::is_valid_decimal_precision(
                array.value(0),
                *precision,
            ))
        }
        _ => Ok(true),
    }
}

#[cfg(test)]
mod tests;
