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

//! The installed TRUNCATE bindings, effects and preparation share each exact owner.

//! Selected Trino split_to_map with per-row parsing and failure attribution.
use std::{collections::HashSet, sync::Arc};

use crate::selected_copy::ByteViewOutputCharge;
use crate::selected_copy::{
    byte_view_write_failure as view_write_failure, observe_byte_view_work as observe_view_work,
};
use crate::selected_strings::SelectedStrings;
use arrow_array::{
    ArrayRef, MapArray, StructArray,
    builder::{MapBuilder, MapFieldNames, StringBuilder},
};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, FieldRef, Fields};
use novarocks_value_arrays::{ByteLayout, build::ValueBuilder};

use super::collection_arrow::{ArrowSite, arrow_failure};
use crate::{
    DataFailureReason, KernelEvaluationControl, KernelFailure, RowDataError, ScalarCallInput,
    SelectedValues, kernel_control::invalid, kernel_input::EvaluationCheckpoints,
};

pub(super) fn result_fields(result: &DataType) -> Result<(&FieldRef, &Fields), KernelFailure> {
    let DataType::Map(entries, false) = result else {
        return Err(invalid("split_to_map requires its declared unsorted MAP"));
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return Err(invalid("split_to_map result requires Struct entries"));
    };
    if fields.len() != 2
        || !matches!(fields[0].data_type(), DataType::Utf8 | DataType::Utf8View)
        || fields[0].data_type() != fields[1].data_type()
    {
        return Err(invalid(
            "split_to_map requires VARCHAR key and value carriers",
        ));
    }
    Ok((entries, fields))
}

#[expect(
    clippy::large_enum_variant,
    reason = "Keep both charged output builders on the evaluation stack without an extra allocation."
)]
enum MapOutput {
    Offsets(MapBuilder<StringBuilder, StringBuilder>),
    View {
        keys: ValueBuilder,
        values: ValueBuilder,
        key_charge: ByteViewOutputCharge,
        value_charge: ByteViewOutputCharge,
        offsets: Vec<i32>,
        validity: BooleanBufferBuilder,
        null_count: usize,
    },
}

impl MapOutput {
    fn new(
        entries: &FieldRef,
        fields: &Fields,
        rows: usize,
        host: Option<&Arc<dyn crate::AggregateStateAllocator>>,
    ) -> Result<Self, KernelFailure> {
        let offset_count = super::collection_arrow::list_offset_entries(rows)?;
        if fields[0].data_type() == &DataType::Utf8View {
            let mut offsets = Vec::new();
            offsets
                .try_reserve_exact(offset_count)
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            offsets.push(0);
            return Ok(Self::View {
                keys: ValueBuilder::new(ByteLayout::Utf8View),
                values: ValueBuilder::new(ByteLayout::Utf8View),
                key_charge: ByteViewOutputCharge::new(host)?,
                value_charge: ByteViewOutputCharge::new(host)?,
                offsets,
                validity: BooleanBufferBuilder::new(rows),
                null_count: 0,
            });
        }
        let names = MapFieldNames {
            entry: entries.name().clone(),
            key: fields[0].name().clone(),
            value: fields[1].name().clone(),
        };
        Ok(Self::Offsets(
            MapBuilder::with_capacity(
                Some(names),
                StringBuilder::new(),
                StringBuilder::new(),
                rows,
            )
            .with_keys_field(Arc::clone(&fields[0]))
            .with_values_field(Arc::clone(&fields[1])),
        ))
    }

    fn pair(
        &mut self,
        key: &str,
        value: &str,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        match self {
            Self::Offsets(builder) => append_pair(builder, key, value),
            Self::View {
                keys,
                values,
                key_charge,
                value_charge,
                ..
            } => {
                for (builder, charge, text) in
                    [(keys, key_charge, key), (values, value_charge, value)]
                {
                    builder
                        .append_str(text, &mut |layout| charge.grow(layout), &mut |units| {
                            observe_view_work(work, units)
                        })
                        .map_err(view_write_failure)?;
                }
                Ok(())
            }
        }
    }

    fn row(&mut self, valid: bool, entry_count: i32) -> Result<(), KernelFailure> {
        match self {
            Self::Offsets(builder) => builder
                .append(valid)
                .map_err(|source| arrow_failure("split_to_map", ArrowSite::Construct, source)),
            Self::View {
                offsets,
                validity,
                null_count,
                ..
            } => {
                offsets.push(entry_count);
                validity.append(valid);
                *null_count += usize::from(!valid);
                Ok(())
            }
        }
    }

    fn finish(
        self,
        entries: &FieldRef,
        fields: &Fields,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let Self::View {
            keys,
            values,
            key_charge,
            value_charge,
            offsets,
            mut validity,
            null_count,
        } = self
        else {
            let Self::Offsets(mut builder) = self else {
                unreachable!()
            };
            return Ok(Arc::new(builder.finish()));
        };
        let keys = key_charge.finish(keys, work)?;
        let values = value_charge.finish(values, work)?;
        work.flush()?;
        let pairs = StructArray::try_new(fields.clone(), vec![keys, values], None)
            .map_err(|source| arrow_failure("split_to_map", ArrowSite::Construct, source))?;
        // SAFETY: each selected row appends the checked, monotonic child
        // count and one matching validity bit.
        let (offsets, nulls) = unsafe {
            let offsets = OffsetBuffer::new_unchecked(offsets.into());
            let nulls =
                (null_count != 0).then(|| NullBuffer::new_unchecked(validity.finish(), null_count));
            (offsets, nulls)
        };
        let array = MapArray::try_new(entries.clone(), offsets, pairs, nulls, false)
            .map_err(|source| arrow_failure("split_to_map", ArrowSite::Construct, source))?;
        Ok(Arc::new(array))
    }
}

pub(super) struct Instance(pub(super) Option<Arc<dyn crate::AggregateStateAllocator>>);

impl crate::ScalarKernelInstance for Instance {
    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        evaluate(input, control, self.0.as_ref())
    }

    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

fn evaluate<'a>(
    input: ScalarCallInput<'_, 'a>,
    control: &dyn KernelEvaluationControl,
    host: Option<&Arc<dyn crate::AggregateStateAllocator>>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    let [string, entries, pairs] = input.arguments() else {
        return Err(invalid("split_to_map requires STRING and two delimiters"));
    };
    let arguments = [*string, *entries, *pairs];
    let [strings, entry_delimiters, pair_delimiters] = arguments.map(|argument| {
        SelectedStrings::bind(argument.array())
            .map_err(|_| invalid("split_to_map received a non-VARCHAR carrier"))
    });
    let arrays = [strings?, entry_delimiters?, pair_delimiters?];
    let target = input.contract().result_type().data_type();
    let (entries, fields) = result_fields(target)?;
    let selection = input.selection();
    let mut work = EvaluationCheckpoints::new(control);
    work.flush()?;
    let mut result = MapOutput::new(entries, fields, selection.len(), host)?;
    let mut errors = Vec::new();
    let mut entry_count = 0;
    for (ordinal, row) in selection.iter().enumerate() {
        work.step()?;
        let indices = arguments.map(|argument| argument.value_row(ordinal, row));
        if arrays
            .into_iter()
            .zip(indices)
            .any(|(array, index)| index >= array.len())
        {
            return Err(invalid("split_to_map selected row is outside its carrier"));
        }
        let row_valid = match arrays
            .into_iter()
            .zip(indices)
            .all(|(array, index)| !array.is_null(index))
        {
            false => false,
            true => {
                let [string, entry_delimiter, pair_delimiter] =
                    std::array::from_fn(|index| arrays[index].value(indices[index]));
                match split_row(string, entry_delimiter, pair_delimiter, &mut work)? {
                    Ok(pairs) => {
                        entry_count = crate::aggregate_scalar::checked_map_output_offset(
                            entry_count,
                            pairs.len(),
                        )?;
                        for (key, value) in pairs {
                            work.step()?;
                            result.pair(key, value, &mut work)?;
                        }
                        true
                    }
                    Err(message) => {
                        errors
                            .try_reserve(1)
                            .map_err(|_| KernelFailure::ResourceExhausted)?;
                        errors.push(RowDataError::with_reason(
                            ordinal,
                            DataFailureReason::Domain(
                                novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT,
                            ),
                            message,
                        ));
                        false
                    }
                }
            }
        };
        result.row(row_valid, entry_count)?;
    }
    work.flush()?;
    let result = result.finish(entries, fields, &mut work)?;
    let output = SelectedValues::try_new_observed::<KernelFailure>(
        selection,
        target,
        result,
        errors.into_boxed_slice(),
        || work.step(),
    )?;
    work.flush()?;
    Ok(output)
}

type SplitPairs<'a> = Vec<(&'a str, &'a str)>;

fn split_row<'a>(
    input: &'a str,
    entry_delimiter: &str,
    pair_delimiter: &str,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Result<SplitPairs<'a>, &'static str>, KernelFailure> {
    if entry_delimiter.is_empty() {
        return Ok(Err("entryDelimiter is empty"));
    }
    if pair_delimiter.is_empty() {
        return Ok(Err("keyValueDelimiter is empty"));
    }
    if entry_delimiter.len() == pair_delimiter.len()
        && split_once_observed(entry_delimiter, pair_delimiter, work)?.is_some()
    {
        return Ok(Err(
            "entryDelimiter and keyValueDelimiter must not be the same",
        ));
    }
    let mut pairs = Vec::new();
    let mut keys = HashSet::new();
    let invalid_entry = "Key-value delimiter must appear exactly once in each entry";
    let mut remaining = input;
    while !remaining.is_empty() {
        work.step()?;
        let (entry, tail) =
            split_once_observed(remaining, entry_delimiter, work)?.unwrap_or((remaining, ""));
        remaining = tail;
        let Some((key, value)) = split_once_observed(entry, pair_delimiter, work)? else {
            return Ok(Err(invalid_entry));
        };
        if split_once_observed(value, pair_delimiter, work)?.is_some() {
            return Ok(Err(invalid_entry));
        }
        keys.try_reserve(1)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        if !keys.insert(key) {
            return Ok(Err("Duplicate keys are not allowed"));
        }
        pairs
            .try_reserve(1)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        pairs.push((key, value));
    }
    Ok(Ok(pairs))
}

fn split_once_observed<'a>(
    text: &'a str,
    delimiter: &str,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<(&'a str, &'a str)>, KernelFailure> {
    let found = crate::string_split_part_core::find_subslice_observed(
        text.as_bytes(),
        delimiter.as_bytes(),
        || work.step(),
    )?;
    // A nonempty UTF-8 delimiter begins at a UTF-8 codepoint boundary.
    Ok(found.map(|offset| (&text[..offset], &text[offset + delimiter.len()..])))
}

fn append_pair(
    output: &mut MapBuilder<StringBuilder, StringBuilder>,
    key: &str,
    value: &str,
) -> Result<(), KernelFailure> {
    let (keys, values) = output.entries();
    for (used, extra) in [
        (keys.values_slice().len(), key.len()),
        (values.values_slice().len(), value.len()),
    ] {
        let offset = i32::try_from(used)
            .map_err(|_| invalid("split_to_map exceeded its checked VARCHAR extent"))?;
        crate::aggregate_scalar::checked_utf8_output_offset(offset, extra)?;
    }
    keys.append_value(key);
    values.append_value(value);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct ObserveScan {
        cancel_at_quantum: bool,
    }
    impl KernelEvaluationControl for ObserveScan {
        fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
            if self.cancel_at_quantum && units == crate::MAX_UNOBSERVED_KERNEL_WORK {
                return Err(KernelFailure::Cancelled);
            }
            Ok(())
        }

        fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
            panic!("literal delimiter search does not wait");
        }
    }

    #[test]
    fn split_to_map_checks_control_while_scanning_one_long_entry() {
        let text = "x".repeat(4096);
        let mut work = EvaluationCheckpoints::new(&ObserveScan {
            cancel_at_quantum: true,
        });
        assert!(matches!(
            split_row(&text, ",", ":", &mut work),
            Err(KernelFailure::Cancelled)
        ));
    }

    #[test]
    fn split_to_map_preserves_text_slices_with_utf8_delimiters_and_trailing_entry_separator() {
        let mut work = EvaluationCheckpoints::new(&ObserveScan {
            cancel_at_quantum: false,
        });
        let text = "甲：α※乙：※";
        let pairs = split_row(text, "※", "：", &mut work).unwrap().unwrap();
        assert_eq!(pairs, vec![("甲", "α"), ("乙", "")]);
        assert!(matches!(
            split_row("甲：α※※", "※", "：", &mut work),
            Ok(Err(_))
        ));
    }
}
