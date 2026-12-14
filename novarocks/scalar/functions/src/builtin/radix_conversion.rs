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
use novarocks_failure_types::BoundedDetail;
use novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT;
use novarocks_value_arrays::{ByteLayout, build::ValueBuilder};

use super::string_measure::SelectedStrings;
use crate::kernel_control::{internal, invalid};
use crate::kernel_input::EvaluationCheckpoints;
use crate::radix::Radix;
use crate::selected_copy::{ByteViewOutputCharge, byte_view_write_failure, observe_byte_view_work};
use crate::{
    AggregateStateAllocator, DataFailureReason, EvaluatedArgument, KernelEvaluationControl,
    KernelFailure, RowDataError, ScalarCallInput, SelectedValues,
};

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
                (Some(number), Some(radix)) => match Radix::new(radix) {
                    Some(radix) => Some(radix.format(number, &mut scratch, || work.step())?),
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
            let Some(base) = Radix::new(radix) else {
                row_error(&mut errors, ordinal, RADIX_ERROR)?;
                values.append_null();
                continue;
            };
            let value = texts.value(text_row);
            if let Some(parsed) = base.parse(value, || work.step())? {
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
