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

//! Selected original Unicode whitespace trimming over borrowed UTF-8 spans.
//! Checks cover requested-layout representability. Arrow construction and
//! allocator internals remain opaque; this is not a formal host memory grant.

use super::string_case::{observe_view_work, view_write_failure};
use super::string_measure::SelectedStrings;
use super::string_trim_core::{StringTrimOp, trimmed_observed};
use crate::selected_copy::ByteViewOutputCharge;
use crate::{
    FunctionArgumentType, KernelEvaluationControl, KernelFailure, ScalarCallInput, SelectedValues,
    kernel_control::{internal, invalid},
    kernel_input::EvaluationCheckpoints,
};
#[cfg(test)]
use arrow_array::Array;
use arrow_array::{ArrayRef, StringArray};
use arrow_buffer::{BooleanBufferBuilder, Buffer, NullBuffer, OffsetBuffer};
use arrow_schema::DataType;
use novarocks_type_contract::ValueLogicalType;
use novarocks_value_arrays::{ByteLayout, access::ByteSource, build::ValueBuilder};
use std::{alloc::Layout, sync::Arc};

fn output_capacity(rows: usize, bytes: usize) -> Result<(), KernelFailure> {
    i32::try_from(bytes).map_err(|_| KernelFailure::ResourceExhausted)?;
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

pub(super) fn evaluate_string_trim<'a>(
    op: StringTrimOp,
    input: ScalarCallInput<'_, 'a>,
    control: &dyn KernelEvaluationControl,
    host: Option<&Arc<dyn crate::AggregateStateAllocator>>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    control.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(control);
    let result = (|| {
        let ([FunctionArgumentType::Value(source)], [argument]) = (
            input.contract().selected().argument_types.as_ref(),
            input.arguments(),
        ) else {
            return Err(invalid(
                "whitespace trimming requires one checked value argument",
            ));
        };
        let target = input.contract().result_type();
        if source.logical_type() != ValueLogicalType::Physical
            || !matches!(source.data_type(), DataType::Utf8 | DataType::Utf8View)
            || target.logical_type() != ValueLogicalType::Physical
            || !matches!(target.data_type(), DataType::Utf8 | DataType::Utf8View)
            || !target.nullable()
        {
            return Err(invalid(
                "whitespace trimming differs from its exact installed profile",
            ));
        }
        if argument.array().data_type() != source.data_type() {
            return Err(internal(
                "whitespace trimming differs from its checked carrier",
            ));
        }
        let values = SelectedStrings::bind(argument.array())?;
        let selection = input.selection();
        if target.data_type() == &DataType::Utf8View {
            let source_layout = ByteLayout::from_data_type(source.data_type())
                .ok_or_else(|| internal("whitespace trimming has an invalid source layout"))?;
            let bytes = ByteSource::parse(argument.array(), source_layout, None)
                .map_err(KernelFailure::from_domain)?;
            let mut output = ValueBuilder::new(ByteLayout::Utf8View);
            let charge = ByteViewOutputCharge::new(host)?;
            let mut grow = |layout| charge.grow(layout);
            for (ordinal, batch_row) in selection.iter().enumerate() {
                let row = argument.value_row(ordinal, batch_row);
                work.step()?;
                if row >= values.len() {
                    return Err(internal(
                        "whitespace trimming selected row is outside its carrier",
                    ));
                }
                if values.is_null(row) {
                    if !source.nullable() {
                        return Err(internal(
                            "whitespace trimming non-null source contains selected SQL NULL",
                        ));
                    }
                    output
                        .append_null(&mut grow, &mut |units| observe_view_work(&mut work, units))
                        .map_err(view_write_failure)?;
                    continue;
                }
                let original = values.value(row);
                let selected = trimmed_observed(op, original, || work.step())?;
                let mut writer = output.begin_row();
                let mut observed = |units| observe_view_work(&mut work, units);
                match bytes
                    .backing_region(row)
                    .map_err(KernelFailure::from_domain)?
                {
                    Some(region) if selected.len() > 12 => {
                        let offset = (selected.as_ptr() as usize)
                            .checked_sub(original.as_ptr() as usize)
                            .ok_or_else(|| internal("trim result precedes its source span"))?;
                        let start = region.offset.checked_add(offset).ok_or_else(|| {
                            internal("trim result offset exceeds its source span")
                        })?;
                        let end = start
                            .checked_add(selected.len())
                            .ok_or_else(|| internal("trim result end exceeds its source span"))?;
                        writer.write_string_region(
                            region.buffer,
                            start..end,
                            selected,
                            &mut grow,
                            &mut observed,
                        )
                    }
                    _ => writer.write_str(selected, &mut grow, &mut observed),
                }
                .map_err(view_write_failure)?;
                writer
                    .commit(&mut grow, &mut observed)
                    .map_err(view_write_failure)?;
            }
            let array = charge.finish(output, &mut work)?;
            return SelectedValues::try_new_observed(
                selection,
                target.data_type(),
                array,
                Box::default(),
                || work.step(),
            );
        }
        output_capacity(selection.len(), 0)?;
        let mut output_bytes = 0usize;
        for (ordinal, batch_row) in selection.iter().enumerate() {
            let row = argument.value_row(ordinal, batch_row);
            work.step()?;
            if row >= values.len() {
                return Err(internal(
                    "whitespace trimming selected row is outside its carrier",
                ));
            }
            if values.is_null(row) {
                if !source.nullable() {
                    return Err(internal(
                        "whitespace trimming non-null source contains selected SQL NULL",
                    ));
                }
                continue;
            }
            let selected = trimmed_observed(op, values.value(row), || work.step())?;
            output_bytes = output_bytes
                .checked_add(selected.len())
                .ok_or(KernelFailure::ResourceExhausted)?;
        }
        output_capacity(selection.len(), output_bytes)?;
        work.flush()?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(output_bytes)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        work.flush()?;
        let mut offsets = Vec::new();
        offsets
            .try_reserve_exact(selection.len() + 1)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        work.flush()?;
        let mut validity = BooleanBufferBuilder::new(selection.len());
        work.flush()?;
        offsets.push(0i32);
        let mut has_null = false;
        for (ordinal, batch_row) in selection.iter().enumerate() {
            let row = argument.value_row(ordinal, batch_row);
            if values.is_null(row) {
                has_null = true;
                validity.append(false);
            } else {
                let selected = trimmed_observed(op, values.value(row), || work.step())?;
                if selected.len() > output_bytes - bytes.len() {
                    return Err(internal(
                        "whitespace trimming exceeded its measured output extent",
                    ));
                }
                for byte in selected.bytes() {
                    bytes.push(byte);
                    work.step()?;
                }
                validity.append(true);
            }
            offsets.push(i32::try_from(bytes.len()).map_err(|_| KernelFailure::ResourceExhausted)?);
            work.step()?;
        }
        if bytes.len() != output_bytes {
            return Err(internal(
                "whitespace trimming differs from its measured output extent",
            ));
        }
        work.flush()?;
        let array = Arc::new(StringArray::new(
            OffsetBuffer::new(offsets.into()),
            Buffer::from(bytes),
            has_null.then(|| NullBuffer::new(validity.finish())),
        )) as ArrayRef;
        work.flush()?;
        SelectedValues::try_new_observed::<KernelFailure>(
            selection,
            target.data_type(),
            array,
            Box::default(),
            || work.step(),
        )
    })();
    if result.as_ref().is_err_and(KernelFailure::is_interruption) {
        return result;
    }
    work.finish()?;
    result
}

#[cfg(test)]
#[path = "string_trim_tests.rs"]
mod tests;
