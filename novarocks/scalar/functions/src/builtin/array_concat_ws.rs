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

//! Array CONCAT_WS skips NULL elements but requires both parent values.
use super::string_concat_core::{ConcatLength, concat_ws_length_observed, emit_concat_ws_observed};
use crate::{
    FunctionArgumentType, KernelEvaluationControl, KernelFailure, ScalarCallContract,
    ScalarCallInput, SelectedValues,
    kernel_control::{internal, invalid},
    kernel_input::EvaluationCheckpoints,
    selected_copy::{
        ByteViewOutputCharge, byte_view_write_failure as write_failure,
        observe_byte_view_work as observe,
    },
    selected_strings::SelectedStrings,
};
use arrow_array::{Array, GenericListArray, OffsetSizeTrait};
use arrow_schema::DataType;
use novarocks_value_arrays::{ByteLayout, build::ValueBuilder};
use std::sync::Arc;

pub(super) fn validate_profile(contract: &ScalarCallContract) -> Result<(), KernelFailure> {
    let [
        FunctionArgumentType::Value(separator),
        FunctionArgumentType::Value(array),
    ] = contract.selected().argument_types.as_ref()
    else {
        return Err(invalid("concat_ws requires a separator and a list"));
    };
    if !matches!(separator.data_type(), DataType::Utf8 | DataType::Utf8View)
        || !matches!(array.data_type(),DataType::List(child)|DataType::LargeList(child) if matches!(child.data_type(),DataType::Utf8|DataType::Utf8View))
        || contract.result_type().data_type() != &DataType::Utf8View
        || !contract.result_type().nullable()
    {
        return Err(invalid("concat_ws differs from the selected array profile"));
    }
    Ok(())
}

pub(super) fn evaluate<'a>(
    input: ScalarCallInput<'_, 'a>,
    control: &dyn KernelEvaluationControl,
    host: Option<&Arc<dyn crate::AggregateStateAllocator>>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    control.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(control);
    let result = match input.arguments()[1].array().data_type() {
        DataType::List(_) => join::<i32>(input, &mut work, host),
        DataType::LargeList(_) => join::<i64>(input, &mut work, host),
        _ => Err(internal("concat_ws list layout changed")),
    };
    work.finish_result(result)
}

fn join<'a, O: OffsetSizeTrait>(
    input: ScalarCallInput<'_, 'a>,
    work: &mut EvaluationCheckpoints<'_>,
    host: Option<&Arc<dyn crate::AggregateStateAllocator>>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    let [separator, array] = input.arguments() else {
        return Err(internal("concat_ws argument count changed"));
    };
    let separators = SelectedStrings::bind(separator.array())?;
    let lists = array
        .array()
        .as_any()
        .downcast_ref::<GenericListArray<O>>()
        .ok_or_else(|| internal("concat_ws list width changed"))?;
    let items = SelectedStrings::bind(lists.values())?;
    let offsets = lists.value_offsets();
    let charge = ByteViewOutputCharge::new(host)?;
    let mut output = ValueBuilder::new(ByteLayout::Utf8View).single_output();
    let mut grow = |layout| charge.grow(layout);
    let mut errors = Vec::new();
    for (ordinal, row) in input.selection().iter().enumerate() {
        work.step()?;
        let sep = separator.value_row(ordinal, row);
        let list = array.value_row(ordinal, row);
        if sep >= separators.len() || list >= lists.len() {
            return Err(internal("concat_ws selected row is out of bounds"));
        }
        if !separators.is_null(sep) && !lists.is_null(list) {
            let sep = separators.value(sep);
            let start = offsets[list]
                .to_usize()
                .ok_or_else(|| internal("invalid concat_ws list start"))?;
            let end = offsets[list + 1]
                .to_usize()
                .ok_or_else(|| internal("invalid concat_ws list end"))?;
            if start > end || end > items.len() {
                return Err(internal("invalid concat_ws list range"));
            }
            let count = 1 + end - start;
            let part = |index: usize| {
                if index == 0 {
                    return Some(sep);
                }
                let child = start + index - 1;
                (!items.is_null(child)).then(|| items.value(child))
            };
            match concat_ws_length_observed(
                count,
                work,
                |_, index| Ok(part(index)),
                |_, _| Ok(()),
                |work, _| work.step(),
            )? {
                ConcatLength::Value(_) => {
                    let mut writer = output.begin_row();
                    emit_concat_ws_observed(
                        count,
                        work,
                        |_| Ok(sep),
                        |_, index| Ok(part(index)),
                        |work, text| {
                            writer
                                .write_str(text, &mut grow, &mut |units| observe(work, units))
                                .map_err(write_failure)
                        },
                        |work, _| work.step(),
                    )?;
                    writer
                        .commit(&mut grow, &mut |units| observe(work, units))
                        .map_err(write_failure)?;
                    continue;
                }
                ConcatLength::TooLong => {
                    errors
                        .try_reserve(1)
                        .map_err(|_| KernelFailure::ResourceExhausted)?;
                    errors.push(crate::RowDataError::with_static_reason(
                        ordinal,
                        crate::DataFailureReason::Domain(
                            novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT,
                        ),
                        "Concatenated string is too large",
                    ));
                }
                ConcatLength::Null => return Err(internal("concat_ws lost its separator")),
            }
        }
        output
            .append_null(&mut grow, &mut |units| observe(work, units))
            .map_err(write_failure)?;
    }
    let array = charge.finish(output, work)?;
    SelectedValues::try_new_observed(
        input.selection(),
        input.contract().result_type().data_type(),
        array,
        errors.into_boxed_slice(),
        || work.step(),
    )
}
