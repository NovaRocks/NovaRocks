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

//! Signed BIGINT conversion to and from radix text.

use std::sync::Arc;

use arrow_array::{Array, Int64Array, builder::Int64Builder};
use novarocks_failure_contract::BoundedDetail;
use novarocks_function_contract::kernel_failure::INVALID_FUNCTION_ARGUMENT;
use novarocks_value_arrays::{ByteLayout, build::ValueBuilder};

use super::string_measure::SelectedStrings;
use crate::kernel_control::{internal, invalid};
use crate::kernel_input::EvaluationCheckpoints;
use crate::selected_copy::{ByteViewOutputCharge, byte_view_write_failure, observe_byte_view_work};
use crate::unicode_decimal::bmp_decimal_digit;
use crate::{
    AggregateStateAllocator, DataFailureReason, EvaluatedArgument, KernelEvaluationControl,
    KernelFailure, RowDataError, ScalarCallInput, SelectedValues,
};

const DIGITS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
const RADIX_ERROR: &str = "Radix must be between 2 and 36";

pub(super) fn format<'a>(
    input: ScalarCallInput<'_, 'a>,
    control: &dyn KernelEvaluationControl,
    host: Option<&Arc<dyn AggregateStateAllocator>>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    let mut work = EvaluationCheckpoints::new(control);
    let result = (|| {
        work.flush()?;
        let [number, radix] = input.arguments() else {
            return Err(invalid("to_base requires two BIGINT arguments"));
        };
        let numbers = bigints(*number)?;
        let radixes = bigints(*radix)?;
        let selection = input.selection();
        let charge = ByteViewOutputCharge::new(host)?;
        let mut output = ValueBuilder::new(ByteLayout::Utf8View);
        let mut grow = |layout| charge.grow(layout);
        let mut errors = Vec::new();
        // The sign is a 65th character for the smallest BIGINT in base two.
        // The selected SQL result retains its declared VARCHAR(64).
        let mut scratch = [0; 65];
        for (ordinal, row) in selection.iter().enumerate() {
            work.step()?;
            let value = match (
                integer_at(*number, numbers, ordinal, row),
                integer_at(*radix, radixes, ordinal, row),
            ) {
                (Some(number), Some(radix)) => match checked_radix(radix) {
                    Some(radix) => Some(format_integer(number, radix, &mut scratch, &mut work)?),
                    None => {
                        row_error(&mut errors, ordinal, RADIX_ERROR)?;
                        None
                    }
                },
                _ => None,
            };
            let mut observe = |units| observe_byte_view_work(&mut work, units);
            match value {
                Some(text) => output.append_str(text, &mut grow, &mut observe),
                None => output.append_null(&mut grow, &mut observe),
            }
            .map_err(byte_view_write_failure)?;
        }
        let output = charge.finish(output, &mut work)?;
        SelectedValues::try_new_observed(
            selection,
            input.contract().result_type().data_type(),
            output,
            errors.into_boxed_slice(),
            || work.step(),
        )
    })();
    work.finish_result(result)
}

pub(super) fn parse<'a>(
    input: ScalarCallInput<'_, 'a>,
    control: &dyn KernelEvaluationControl,
) -> Result<SelectedValues<'a>, KernelFailure> {
    let mut work = EvaluationCheckpoints::new(control);
    let result = (|| {
        work.flush()?;
        let [text, radix] = input.arguments() else {
            return Err(invalid("from_base requires VARCHAR and BIGINT arguments"));
        };
        let texts = SelectedStrings::bind(text.array())?;
        let radixes = bigints(*radix)?;
        let selection = input.selection();
        let mut values = Int64Builder::with_capacity(selection.len());
        let mut errors = Vec::new();
        for (ordinal, row) in selection.iter().enumerate() {
            work.step()?;
            let text_row = text.value_row(ordinal, row);
            let radix = integer_at(*radix, radixes, ordinal, row);
            let (false, Some(radix)) = (texts.is_null(text_row), radix) else {
                values.append_null();
                continue;
            };
            let Some(radix) = checked_radix(radix) else {
                row_error(&mut errors, ordinal, RADIX_ERROR)?;
                values.append_null();
                continue;
            };
            let value = texts.value(text_row);
            if let Some(parsed) = parse_integer(value, radix, &mut work)? {
                values.append_value(parsed);
            } else {
                let message = BoundedDetail::truncating_display(format_args!(
                    "Not a valid base-{radix} number: {value}"
                ));
                row_error(&mut errors, ordinal, message.as_str())?;
                values.append_null();
            }
        }
        SelectedValues::try_new_observed(
            selection,
            input.contract().result_type().data_type(),
            Arc::new(values.finish()),
            errors.into_boxed_slice(),
            || work.step(),
        )
    })();
    work.finish_result(result)
}

fn bigints(argument: EvaluatedArgument<'_>) -> Result<&Int64Array, KernelFailure> {
    argument
        .array()
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| {
            internal("radix conversion argument differs from its checked BIGINT carrier")
        })
}

fn integer_at(
    argument: EvaluatedArgument<'_>,
    values: &Int64Array,
    ordinal: usize,
    row: usize,
) -> Option<i64> {
    let index = argument.value_row(ordinal, row);
    values.is_valid(index).then(|| values.value(index))
}

fn row_error(
    errors: &mut Vec<RowDataError>,
    ordinal: usize,
    message: &str,
) -> Result<(), KernelFailure> {
    errors
        .try_reserve(1)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    errors.push(RowDataError::with_reason(
        ordinal,
        DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
    ));
    Ok(())
}

fn checked_radix(radix: i64) -> Option<u32> {
    (2..=36).contains(&radix).then_some(radix as u32)
}

fn format_integer<'a>(
    value: i64,
    radix: u32,
    scratch: &'a mut [u8; 65],
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<&'a str, KernelFailure> {
    let mut magnitude = value.unsigned_abs();
    let radix = u64::from(radix);
    let mut start = scratch.len();
    loop {
        work.step()?;
        start -= 1;
        scratch[start] = DIGITS[(magnitude % radix) as usize];
        magnitude /= radix;
        if magnitude == 0 {
            break;
        }
    }
    if value < 0 {
        start -= 1;
        scratch[start] = b'-';
    }
    std::str::from_utf8(&scratch[start..])
        .map_err(|_| internal("radix conversion emitted invalid ASCII"))
}

fn parse_integer(
    value: &str,
    radix: u32,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<i64>, KernelFailure> {
    let (negative, digits) = match value.as_bytes().first() {
        Some(b'-') => (true, &value[1..]),
        Some(b'+') => (false, &value[1..]),
        _ => (false, value),
    };
    if digits.is_empty() {
        return Ok(None);
    }

    // Accumulate a negative number so the signed minimum remains representable.
    let radix = i64::from(radix);
    let mut result = 0_i64;
    for ch in digits.chars() {
        work.step()?;
        let digit = match ch {
            'Ａ'..='Ｚ' => Some(i64::from(u32::from(ch) - u32::from('Ａ')) + 10),
            'ａ'..='ｚ' => Some(i64::from(u32::from(ch) - u32::from('ａ')) + 10),
            ch if ch.is_ascii() => ch.to_digit(36).map(i64::from),
            ch => bmp_decimal_digit(ch, work)?,
        };
        let Some(digit) = digit.filter(|digit| *digit < radix) else {
            return Ok(None);
        };
        let Some(next) = result
            .checked_mul(radix)
            .and_then(|num| num.checked_sub(digit))
        else {
            return Ok(None);
        };
        result = next;
    }
    Ok(if negative {
        Some(result)
    } else {
        result.checked_neg()
    })
}
