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

//! Selected registered UTF-8 concatenation over borrowed input spans.
//! Requested-layout representability is checked before output allocation.
//! Arrow construction and allocator internals are opaque, not a host grant.

use crate::selected_copy::ByteViewOutputCharge;
use crate::{
    EvaluatedArgument, FunctionArgumentType, KernelEvaluationControl, KernelFailure,
    ScalarCallInput, SelectedValues,
    kernel_control::{check_i32_output_extent, internal, invalid, reserve_local_output},
    kernel_input::EvaluationCheckpoints,
};
use arrow_array::{Array, ArrayRef, BinaryArray, BinaryViewArray, StringArray, StringViewArray};
use arrow_buffer::{BooleanBufferBuilder, Buffer, NullBuffer, OffsetBuffer};
use arrow_schema::DataType;
use novarocks_scalar_types::{
    CharacterKind, FunctionIntrinsicRowError, ValueKind, ValueLogicalType,
};
use novarocks_value_arrays::{ByteLayout, build::ValueBuilder};
use std::{alloc::Layout, sync::Arc};

use crate::selected_copy::{
    byte_view_write_failure as view_write_failure, observe_byte_view_work as observe_view_work,
};
use crate::selected_strings::SelectedStrings;

use super::string_concat_core::{ConcatLength, concat_length_observed, emit_concat_observed};

impl ConcatLength {
    pub(super) fn data_error(self, ordinal: usize) -> Option<crate::RowDataError> {
        (self == Self::TooLong).then(|| {
            crate::RowDataError::with_reason(
                ordinal,
                crate::DataFailureReason::Domain(
                    novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT,
                ),
                "Concatenated string is too large",
            )
        })
    }
}

fn output_capacity(rows: usize, bytes: usize) -> Result<(), KernelFailure> {
    check_i32_output_extent(bytes)?;
    let offsets = rows
        .checked_add(1)
        .ok_or(KernelFailure::ResourceExhausted)?;
    let offsets = Layout::array::<i32>(offsets)
        .map_err(|_| KernelFailure::ResourceExhausted)?
        .size();
    let bitmap = rows
        .checked_add(63)
        .map(|bits| bits / 64)
        .and_then(|words| words.checked_mul(8))
        .ok_or(KernelFailure::ResourceExhausted)?;
    Layout::array::<u8>(bitmap).map_err(|_| KernelFailure::ResourceExhausted)?;
    bytes
        .checked_add(offsets)
        .and_then(|value| value.checked_add(bitmap))
        .ok_or(KernelFailure::ResourceExhausted)?;
    Ok(())
}

fn value_bytes<'a>(argument: EvaluatedArgument<'a>, row: usize) -> Result<&'a [u8], KernelFailure> {
    let array = argument.array().as_any();
    if let Some(array) = array.downcast_ref::<StringArray>() {
        Ok(array.value(row).as_bytes())
    } else if let Some(array) = array.downcast_ref::<StringViewArray>() {
        Ok(array.value(row).as_bytes())
    } else if let Some(array) = array.downcast_ref::<BinaryViewArray>() {
        Ok(array.value(row))
    } else if let Some(array) = array.downcast_ref::<BinaryArray>() {
        Ok(array.value(row))
    } else {
        Err(internal("concat selected carrier is not Utf8 or Binary"))
    }
}

fn row_length(
    input: &ScalarCallInput<'_, '_>,
    ordinal: usize,
    batch_row: usize,
    left_char_width: Option<usize>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(ConcatLength, usize), KernelFailure> {
    let mut context = (input, ordinal, batch_row, work);
    let length =
        concat_length_observed(input.arguments().len(), &mut context, |context, index| {
            let argument = context.0.arguments()[index];
            let FunctionArgumentType::Value(source) =
                &context.0.contract().selected().argument_types[index]
            else {
                return Err(invalid("concat requires only checked value arguments"));
            };
            let values = argument.array();
            let row = argument.value_row(context.1, context.2);
            context.3.step()?;
            if row >= values.len() {
                return Err(internal("concat selected row is outside its carrier"));
            }
            if values.is_null(row) {
                if !source.nullable() {
                    return Err(internal(
                        "concat non-null source contains selected SQL NULL",
                    ));
                }
                Ok(None)
            } else {
                value_bytes(argument, row).map(Some)
            }
        })?;
    let (ConcatLength::Value(length), Some(width), [left, right]) =
        (&length, left_char_width, input.arguments())
    else {
        return Ok((length, 0));
    };
    let left = value_bytes(*left, left.value_row(ordinal, batch_row))?;
    let right = value_bytes(*right, right.value_row(ordinal, batch_row))?;
    let padding = char_concat_padding(left, right, width, context.3)?;
    let padded = length
        .checked_add(padding)
        .ok_or(KernelFailure::ResourceExhausted)?;
    Ok((ConcatLength::Value(padded), padding))
}

fn char_concat_padding(
    left: &[u8],
    right: &[u8],
    width: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<usize, KernelFailure> {
    if right.is_empty() {
        return Ok(0);
    }
    // The StringArray carrier has validated UTF-8. Count code points while
    // observing each traversed byte, including continuation bytes.
    let mut code_points = 0;
    for byte in left {
        work.step()?;
        if byte & 0b1100_0000 != 0b1000_0000 {
            code_points += 1;
        }
    }
    width
        .checked_sub(code_points)
        .ok_or_else(|| internal("concat CHAR source exceeds its declared width"))
}

fn left_char_width(input: ScalarCallInput<'_, '_>) -> Result<Option<usize>, KernelFailure> {
    let ValueKind::BoundedCharacter(result) = input.contract().result_type().value_type().kind()
    else {
        return Ok(None);
    };
    if result.kind() != CharacterKind::Char {
        return Ok(None);
    }
    let [
        FunctionArgumentType::Value(left),
        FunctionArgumentType::Value(right),
    ] = input.contract().selected().argument_types.as_ref()
    else {
        return Err(invalid("CHAR concat requires two checked CHAR arguments"));
    };
    let (ValueKind::BoundedCharacter(left), ValueKind::BoundedCharacter(right)) =
        (left.value_type().kind(), right.value_type().kind())
    else {
        return Err(invalid("CHAR concat requires two checked CHAR arguments"));
    };
    if left.kind() != CharacterKind::Char
        || right.kind() != CharacterKind::Char
        || left.length() + right.length() != result.length()
    {
        return Err(invalid("CHAR concat differs from its checked widths"));
    }
    Ok(Some(left.length() as usize))
}

pub(super) fn evaluate_string_concat<'a>(
    input: ScalarCallInput<'_, 'a>,
    host: Option<&Arc<dyn crate::AggregateStateAllocator>>,
    control: &dyn KernelEvaluationControl,
) -> Result<SelectedValues<'a>, KernelFailure> {
    control.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(control);
    let result = (|| {
        let selected = input.contract().selected();
        let target = input.contract().result_type();
        let trino = input.contract().effects().own_row_error == FunctionIntrinsicRowError::MayRaise;
        let left_char_width = left_char_width(input)?;
        let min_arity = if trino { 2 } else { 1 };
        if input.arguments().len() < min_arity
            || selected.argument_types.len() != input.arguments().len()
            || target.logical_type() != ValueLogicalType::Physical
            || !matches!(
                target.data_type(),
                DataType::Utf8 | DataType::Utf8View | DataType::Binary | DataType::BinaryView
            )
            || (!target.nullable() && left_char_width.is_none())
        {
            return Err(invalid(
                "concat differs from its installed variadic Utf8 profile",
            ));
        }
        for (argument, ty) in input.arguments().iter().zip(selected.argument_types.iter()) {
            let FunctionArgumentType::Value(source) = ty else {
                return Err(invalid("concat requires only checked value arguments"));
            };
            if source.logical_type() != ValueLogicalType::Physical
                || !matches!(
                    (source.data_type(), target.data_type()),
                    (
                        DataType::Utf8 | DataType::Utf8View,
                        DataType::Utf8 | DataType::Utf8View
                    ) | (
                        DataType::Binary | DataType::BinaryView,
                        DataType::Binary | DataType::BinaryView
                    )
                )
            {
                return Err(invalid(
                    "concat selected source is outside its installed profile",
                ));
            }
            if argument.array().data_type() != source.data_type() {
                return Err(internal(
                    "concat selected carrier differs from its checked type",
                ));
            }
            work.step()?;
        }
        let selection = input.selection();
        if matches!(
            target.data_type(),
            DataType::Utf8View | DataType::BinaryView
        ) {
            return concat_view(input, left_char_width, trino, host, &mut work);
        }
        output_capacity(selection.len(), 0)?;
        let mut output_bytes = 0usize;
        for (ordinal, batch_row) in selection.iter().enumerate() {
            if let (ConcatLength::Value(length), _) =
                row_length(&input, ordinal, batch_row, left_char_width, &mut work)?
            {
                output_bytes = output_bytes
                    .checked_add(length)
                    .ok_or(KernelFailure::ResourceExhausted)?;
            }
            work.step()?;
        }
        output_capacity(selection.len(), output_bytes)?;
        work.flush()?;
        let mut bytes = reserve_local_output(output_bytes, "concat output bytes")?;
        work.flush()?;
        let mut offsets = reserve_local_output(selection.len() + 1, "concat output offsets")?;
        work.flush()?;
        let mut validity = BooleanBufferBuilder::new(selection.len());
        work.flush()?;
        offsets.push(0i32);
        let mut has_null = false;
        let mut errors = Vec::new();
        for (ordinal, batch_row) in selection.iter().enumerate() {
            let (length, padding) =
                row_length(&input, ordinal, batch_row, left_char_width, &mut work)?;
            match length {
                length @ (ConcatLength::Null | ConcatLength::TooLong) => {
                    if trino && let Some(error) = length.data_error(ordinal) {
                        errors
                            .try_reserve(1)
                            .map_err(|_| KernelFailure::ResourceExhausted)?;
                        errors.push(error);
                    }
                    has_null = true;
                    validity.append(false);
                }
                ConcatLength::Value(length) => {
                    if length > output_bytes - bytes.len() {
                        return Err(internal("concat exceeded its measured output extent"));
                    }
                    let mut context = (&input, ordinal, batch_row, &mut bytes, &mut work, padding);
                    emit_concat_observed(
                        input.arguments().len(),
                        &mut context,
                        |context, index| {
                            let argument = context.0.arguments()[index];
                            value_bytes(argument, argument.value_row(context.1, context.2))
                        },
                        |context, text| {
                            for byte in text {
                                context.3.push(*byte);
                                context.4.step()?;
                            }
                            for _ in 0..std::mem::take(&mut context.5) {
                                context.3.push(b' ');
                                context.4.step()?;
                            }
                            Ok(())
                        },
                        |context, _| context.4.step(),
                    )?;
                    validity.append(true);
                }
            }
            offsets.push(i32::try_from(bytes.len()).map_err(|_| KernelFailure::ResourceExhausted)?);
            work.step()?;
        }
        if bytes.len() != output_bytes {
            return Err(internal("concat differs from its measured output extent"));
        }
        work.flush()?;
        let offsets = OffsetBuffer::new(offsets.into());
        let bytes = Buffer::from(bytes);
        let nulls = has_null.then(|| NullBuffer::new(validity.finish()));
        let array: ArrayRef = if target.data_type() == &DataType::Binary {
            Arc::new(BinaryArray::new(offsets, bytes, nulls))
        } else {
            Arc::new(StringArray::new(offsets, bytes, nulls))
        };
        work.flush()?;
        SelectedValues::try_new_observed::<KernelFailure>(
            selection,
            target.data_type(),
            array,
            errors.into_boxed_slice(),
            || work.step(),
        )
    })();
    work.finish_result(result)
}

#[cfg(test)]
#[path = "string_concat_tests.rs"]
mod tests;

fn concat_view<'a>(
    input: ScalarCallInput<'_, 'a>,
    left_char_width: Option<usize>,
    trino: bool,
    host: Option<&Arc<dyn crate::AggregateStateAllocator>>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    let target = input.contract().result_type().data_type();
    let layout = ByteLayout::from_data_type(target)
        .ok_or_else(|| internal("concat view lacks its checked output layout"))?;
    let mut output = ValueBuilder::new(layout);
    let charge = ByteViewOutputCharge::new(host)?;
    let mut grow = |layout| charge.grow(layout);
    let mut errors = Vec::new();
    let selection = input.selection();
    for (ordinal, batch) in selection.iter().enumerate() {
        let (length, padding) = row_length(&input, ordinal, batch, left_char_width, work)?;
        if !matches!(length, ConcatLength::Value(_)) {
            if trino && let Some(error) = length.data_error(ordinal) {
                errors
                    .try_reserve(1)
                    .map_err(|_| KernelFailure::ResourceExhausted)?;
                errors.push(error);
            }
            output
                .append_null(&mut grow, &mut |units| observe_view_work(work, units))
                .map_err(view_write_failure)?;
            continue;
        }
        let mut row = output.begin_row();
        for (position, &argument) in input.arguments().iter().enumerate() {
            work.step()?;
            let at = argument.value_row(ordinal, batch);
            let padding = if position == 0 { padding } else { 0 };
            if padding == 0 {
                row.write_array_value(argument.array().as_ref(), at, &mut grow, &mut |units| {
                    observe_view_work(work, units)
                })
                .map_err(view_write_failure)?;
            } else {
                let strings = SelectedStrings::bind(argument.array())?;
                row.write_str(strings.value(at), &mut grow, &mut |units| {
                    observe_view_work(work, units)
                })
                .map_err(view_write_failure)?;
                for _ in 0..padding {
                    row.write_str(" ", &mut grow, &mut |units| observe_view_work(work, units))
                        .map_err(view_write_failure)?;
                }
            }
        }
        row.commit(&mut grow, &mut |units| observe_view_work(work, units))
            .map_err(view_write_failure)?;
    }
    let values = charge.finish(output, work)?;
    SelectedValues::try_new_observed(selection, target, values, errors.into_boxed_slice(), || {
        work.step()
    })
}
