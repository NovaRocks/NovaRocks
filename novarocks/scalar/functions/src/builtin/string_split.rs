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

//! Original SPLIT computation shared by full-array v1 and selected calls.
use crate::kernel_control::{internal, invalid};
use crate::kernel_input::EvaluationCheckpoints;
use crate::selected_copy::ByteViewOutputCharge;
use crate::selected_copy::byte_view_write_failure as view_write_failure;
use crate::selected_strings::SelectedStrings;
use crate::{
    FunctionArgumentType, KernelEvaluationControl, KernelFailure, RowDataError, ScalarCallContract,
    ScalarCallInput, SelectedValues, Selection,
};
use arrow_array::ListArray;
use arrow_array::builder::{ListBuilder, StringBuilder};
use arrow_array::{Array, ArrayRef, StringArray};
use arrow_array::{Int32Array, Int64Array};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, FieldRef};
use novarocks_scalar_types::{FunctionIntrinsicRowError, ValueLogicalType};
use novarocks_value_arrays::{ByteLayout, build::ValueBuilder};
use std::sync::Arc;
enum StringIntegerArray<'a> {
    Integer(&'a Int32Array),
    Bigint(&'a Int64Array),
}

impl<'a> StringIntegerArray<'a> {
    fn read(array: &'a dyn Array) -> Result<Self, KernelFailure> {
        let array = array.as_any();
        if let Some(values) = array.downcast_ref::<Int64Array>() {
            Ok(Self::Bigint(values))
        } else if let Some(values) = array.downcast_ref::<Int32Array>() {
            Ok(Self::Integer(values))
        } else {
            Err(internal(
                "selected string argument is not an integer carrier",
            ))
        }
    }

    fn value(&self, row: usize) -> i64 {
        match self {
            Self::Integer(array) => i64::from(array.value(row)),
            Self::Bigint(array) => array.value(row),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Observation {
    Step,
    OpaqueBoundary,
}
#[derive(Debug)]
enum SplitContract {
    FirstStringRequired,
    SecondStringRequired,
    LengthMismatch,
}
impl std::fmt::Display for SplitContract {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::FirstStringRequired => {
                f.write_str("split: first argument must be a string array")
            }
            Self::SecondStringRequired => {
                f.write_str("split: second argument must be a string array")
            }
            Self::LengthMismatch => f.write_str("split: argument length mismatch"),
        }
    }
}
impl std::error::Error for SplitContract {}
impl novarocks_failure_types::FailureProjection for SplitContract {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact, FailureReason, domain};
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::KERNEL, std::num::NonZeroU16::new(368).unwrap()),
        )
    }
}
impl novarocks_failure_types::OuterFailureProjection for SplitContract {}
// Check the actual List and child Utf8 formats before either builder appends.
// No representable input prefix or memory grant is inferred from these facts.
fn append_piece(
    builder: &mut ListBuilder<StringBuilder>,
    piece: &str,
    row_children: &mut usize,
    child_offset: &mut i32,
    byte_offset: &mut i32,
) -> Result<(), KernelFailure> {
    // Every previously successful append bounded this count by i32::MAX.
    let next_row = *row_children + 1;
    crate::aggregate_scalar::checked_list_output_offset(0, next_row)?;
    let next_child = crate::aggregate_scalar::checked_list_output_offset(*child_offset, 1)?;
    let next_byte = crate::aggregate_scalar::checked_utf8_output_offset(*byte_offset, piece.len())?;
    builder.values().append_value(piece);
    *row_children = next_row;
    *child_offset = next_child;
    *byte_offset = next_byte;
    Ok(())
}
fn sources<'a>(
    left: &'a dyn Array,
    right: &'a dyn Array,
) -> Result<(&'a StringArray, &'a StringArray), KernelFailure> {
    let left = left
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| KernelFailure::from_domain(SplitContract::FirstStringRequired))?;
    let right = right
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| KernelFailure::from_domain(SplitContract::SecondStringRequired))?;
    Ok((left, right))
}
enum SplitOutput {
    Offsets {
        builder: ListBuilder<StringBuilder>,
        byte_offset: i32,
    },
    View {
        child: ValueBuilder,
        field: FieldRef,
        offsets: Vec<i32>,
        validity: BooleanBufferBuilder,
        null_count: usize,
        charge: ByteViewOutputCharge,
    },
}

impl SplitOutput {
    fn offsets(field: Option<&FieldRef>) -> Self {
        let mut builder = ListBuilder::new(StringBuilder::new());
        if let Some(field) = field {
            builder = builder.with_field(field.clone());
        }
        Self::Offsets {
            builder,
            byte_offset: 0,
        }
    }

    fn view(
        field: &FieldRef,
        rows: usize,
        host: Option<&Arc<dyn crate::AggregateStateAllocator>>,
    ) -> Result<Self, KernelFailure> {
        let count = super::collection_arrow::list_offset_entries(rows)?;
        let mut offsets = Vec::new();
        offsets
            .try_reserve_exact(count)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        offsets.push(0);
        Ok(Self::View {
            child: ValueBuilder::new(ByteLayout::Utf8View),
            field: field.clone(),
            offsets,
            validity: BooleanBufferBuilder::new(rows),
            null_count: 0,
            charge: ByteViewOutputCharge::new(host)?,
        })
    }

    fn piece(
        &mut self,
        piece: &str,
        row_children: &mut usize,
        child_offset: &mut i32,
        observe: &mut impl FnMut(Observation) -> Result<(), KernelFailure>,
    ) -> Result<(), KernelFailure> {
        match self {
            Self::Offsets {
                builder,
                byte_offset,
            } => append_piece(builder, piece, row_children, child_offset, byte_offset),
            Self::View { child, charge, .. } => {
                let next_child =
                    crate::aggregate_scalar::checked_list_output_offset(*child_offset, 1)?;
                child
                    .append_str(piece, &mut |layout| charge.grow(layout), &mut |units| {
                        if units == 0 {
                            return observe(Observation::OpaqueBoundary);
                        }
                        for _ in 0..units {
                            observe(Observation::Step)?;
                        }
                        Ok(())
                    })
                    .map_err(view_write_failure)?;
                *row_children += 1;
                *child_offset = next_child;
                Ok(())
            }
        }
    }

    fn row(&mut self, valid: bool, child_offset: i32) {
        match self {
            Self::Offsets { builder, .. } => builder.append(valid),
            Self::View {
                offsets,
                validity,
                null_count,
                ..
            } => {
                offsets.push(child_offset);
                validity.append(valid);
                *null_count += usize::from(!valid);
            }
        }
    }

    fn finish_offsets(self) -> ArrayRef {
        let Self::Offsets { mut builder, .. } = self else {
            unreachable!("the original offsets caller installed an offsets output");
        };
        Arc::new(builder.finish())
    }

    fn finish(self, work: &mut EvaluationCheckpoints<'_>) -> Result<ArrayRef, KernelFailure> {
        let Self::View {
            child,
            field,
            offsets,
            mut validity,
            null_count,
            charge,
        } = self
        else {
            return Ok(self.finish_offsets());
        };
        let child = charge.finish(child, work)?;
        work.flush()?;
        // SAFETY: the selected loop closes one monotonically nondecreasing
        // offset and one validity bit per row. Each child matches the field.
        let array = unsafe {
            ListArray::new_unchecked(
                field,
                OffsetBuffer::new_unchecked(offsets.into()),
                child,
                (null_count != 0).then(|| NullBuffer::new_unchecked(validity.finish(), null_count)),
            )
        };
        Ok(Arc::new(array))
    }
}

fn evaluate_rows(
    left: SelectedStrings<'_>,
    right: SelectedStrings<'_>,
    selection: Selection<'_>,
    mut address: impl FnMut(usize, usize) -> (usize, usize),
    limit: impl Fn(usize, usize) -> Result<Option<i64>, KernelFailure>,
    trino: bool,
    output: impl FnOnce() -> Result<SplitOutput, KernelFailure>,
    observe: &mut impl FnMut(Observation) -> Result<(), KernelFailure>,
) -> Result<(SplitOutput, Box<[RowDataError]>), KernelFailure> {
    observe(Observation::OpaqueBoundary)?;
    let mut output = output()?;
    let mut child_offset = 0i32;
    let mut errors = Vec::new();
    observe(Observation::OpaqueBoundary)?;
    for (ordinal, batch_row) in selection.iter().enumerate() {
        let (row, delimiter_row) = address(ordinal, batch_row);
        observe(Observation::Step)?;
        if row >= left.len() || delimiter_row >= right.len() {
            return Err(internal("split selected address is out of bounds"));
        }
        if left.is_null(row) || right.is_null(delimiter_row) {
            observe(Observation::OpaqueBoundary)?;
            output.row(false, child_offset);
            observe(Observation::OpaqueBoundary)?;
            continue;
        }
        let mut row_children = 0usize;
        let haystack = left.value(row);
        let delimiter = right.value(delimiter_row);
        let Some(limit) = limit(ordinal, batch_row)? else {
            observe(Observation::OpaqueBoundary)?;
            output.row(false, child_offset);
            observe(Observation::OpaqueBoundary)?;
            continue;
        };
        if trino {
            let error = if limit <= 0 {
                Some("Limit must be positive")
            } else if limit > i64::from(i32::MAX) {
                Some("Limit is too large")
            } else if delimiter.is_empty() {
                Some("The delimiter may not be the empty string")
            } else {
                None
            };
            if let Some(error) = error {
                observe(Observation::OpaqueBoundary)?;
                errors
                    .try_reserve(1)
                    .map_err(|_| KernelFailure::ResourceExhausted)?;
                errors.push(RowDataError::with_reason(
                    ordinal,
                    crate::DataFailureReason::Domain(
                        novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT,
                    ),
                    error,
                ));
                output.row(false, child_offset);
                observe(Observation::OpaqueBoundary)?;
                continue;
            }
        }
        if delimiter.is_empty() {
            for ch in haystack.chars() {
                observe(Observation::Step)?;
                let mut buf = [0u8; 4];
                let s = ch.encode_utf8(&mut buf);
                observe(Observation::OpaqueBoundary)?;
                output.piece(s, &mut row_children, &mut child_offset, observe)?;
                observe(Observation::OpaqueBoundary)?;
            }
            observe(Observation::OpaqueBoundary)?;
            output.row(true, child_offset);
            observe(Observation::OpaqueBoundary)?;
            continue;
        }
        let mut start = 0usize;
        while row_children + 1 < limit as usize {
            observe(Observation::OpaqueBoundary)?;
            let found = haystack[start..].find(delimiter);
            observe(Observation::OpaqueBoundary)?;
            let Some(pos) = found else {
                break;
            };
            let end = start + pos;
            observe(Observation::OpaqueBoundary)?;
            output.piece(
                &haystack[start..end],
                &mut row_children,
                &mut child_offset,
                observe,
            )?;
            observe(Observation::OpaqueBoundary)?;
            start = end + delimiter.len();
            observe(Observation::Step)?;
        }
        observe(Observation::OpaqueBoundary)?;
        output.piece(
            &haystack[start..],
            &mut row_children,
            &mut child_offset,
            observe,
        )?;
        output.row(true, child_offset);
        observe(Observation::OpaqueBoundary)?;
    }
    observe(Observation::OpaqueBoundary)?;
    Ok((output, errors.into_boxed_slice()))
}
pub fn evaluate_required(left: &ArrayRef, right: &ArrayRef) -> Result<ArrayRef, KernelFailure> {
    let (left, right) = sources(left.as_ref(), right.as_ref())?;
    if right.len() != left.len() {
        return Err(KernelFailure::from_domain(SplitContract::LengthMismatch));
    }
    evaluate_rows(
        SelectedStrings::Offsets(left),
        SelectedStrings::Offsets(right),
        Selection::all(left.len()),
        |_, row| (row, row),
        |_, _| Ok(Some(i64::from(i32::MAX))),
        false,
        || Ok(SplitOutput::offsets(None)),
        &mut |_| Ok(()),
    )
    .map(|(result, _)| result.finish_offsets())
}
pub fn evaluate_observed(
    left: &dyn Array,
    right: &dyn Array,
    selection: Selection<'_>,
    address: impl FnMut(usize, usize) -> (usize, usize),
    observe: &mut impl FnMut(Observation) -> Result<(), KernelFailure>,
) -> Result<ArrayRef, KernelFailure> {
    let (left, right) = sources(left, right)?;
    let (result, _) = evaluate_rows(
        SelectedStrings::Offsets(left),
        SelectedStrings::Offsets(right),
        selection,
        address,
        |_, _| Ok(Some(i64::from(i32::MAX))),
        false,
        || Ok(SplitOutput::offsets(None)),
        observe,
    )?;
    let result = result.finish_offsets();
    observe(Observation::OpaqueBoundary)?;
    Ok(result)
}
pub(super) fn validate_profile(
    contract: &ScalarCallContract,
    mut step: impl FnMut() -> Result<(), KernelFailure>,
) -> Result<(), KernelFailure> {
    let types = &contract.selected().argument_types;
    if !matches!(types.len(), 2 | 3) {
        return Err(invalid(
            "split requires two text arguments and an optional limit",
        ));
    }
    let mut nullable = false;
    for (index, ty) in types.iter().enumerate() {
        step()?;
        let FunctionArgumentType::Value(source) = ty else {
            return Err(invalid("split requires value arguments"));
        };
        if source.logical_type() != ValueLogicalType::Physical
            || !(if index < 2 {
                matches!(source.data_type(), DataType::Utf8 | DataType::Utf8View)
            } else {
                source.data_type() == &DataType::Int64
            })
        {
            return Err(invalid("split requires its exact Physical Utf8 arguments"));
        }
        nullable |= source.nullable();
    }
    let target = contract.result_type();
    step()?;
    // The item has the first argument's VARCHAR width and the ordinary
    // output layout, independently of the input reader's offset width.
    let FunctionArgumentType::Value(source) = &types[0] else {
        unreachable!("checked split value argument")
    };
    let item_matches = if target.logical_type() != ValueLogicalType::Physical {
        false
    } else {
        match (target.value_type().kind(), target.data_type()) {
            (novarocks_scalar_types::ValueKind::List(_), DataType::List(item)) => {
                step()?;
                if item.name() != "item" || !item.is_nullable() {
                    false
                } else if let Some(child) = target.typed_binding().borrowed().child_at(0) {
                    step()?;
                    child.value_type().nullable()
                        && item.data_type() == &DataType::Utf8View
                        && source.value_type().kind() == child.value_type().kind()
                } else {
                    false
                }
            }
            _ => false,
        }
    };
    if !item_matches || (nullable && !target.nullable()) {
        return Err(invalid(
            "split differs from its exact List Utf8 result contract",
        ));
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
    let result = (|| {
        validate_profile(input.contract(), || work.step())?;
        if input.arguments().len() != input.contract().selected().argument_types.len() {
            return Err(invalid("split selected argument arity differs"));
        }
        let selection = input.selection();
        for (arg, ty) in input
            .arguments()
            .iter()
            .zip(input.contract().selected().argument_types.iter())
        {
            let FunctionArgumentType::Value(source) = ty else {
                unreachable!("validated values")
            };
            if arg.array().data_type() != source.data_type() {
                return Err(internal(
                    "split selected carrier differs from its checked type",
                ));
            }
            work.flush()?;
            let nulls = arg.array().logical_nulls();
            work.flush()?;
            for (ordinal, row) in selection.iter().enumerate() {
                let row = arg.value_row(ordinal, row);
                work.step()?;
                if row >= arg.array().len() {
                    return Err(internal("split selected address is out of bounds"));
                }
                if !source.nullable() && nulls.as_ref().is_some_and(|n| n.is_null(row)) {
                    return Err(internal("split non-null selected source contains SQL NULL"));
                }
            }
        }
        let left = SelectedStrings::bind(input.arguments()[0].array())
            .map_err(|_| KernelFailure::from_domain(SplitContract::FirstStringRequired))?;
        let right = SelectedStrings::bind(input.arguments()[1].array())
            .map_err(|_| KernelFailure::from_domain(SplitContract::SecondStringRequired))?;
        let limit = input.arguments().get(2);
        let limits = limit
            .map(|arg| StringIntegerArray::read(arg.array().as_ref()))
            .transpose()?;
        let trino = input.contract().effects().own_row_error == FunctionIntrinsicRowError::MayRaise;
        let DataType::List(field) = input.contract().result_type().data_type() else {
            return Err(invalid("split requires a checked list result"));
        };
        let (out, errors) = evaluate_rows(
            left,
            right,
            selection,
            |ordinal, row| {
                (
                    input.arguments()[0].value_row(ordinal, row),
                    input.arguments()[1].value_row(ordinal, row),
                )
            },
            |ordinal, row| {
                let Some((limit, limits)) = limit.zip(limits.as_ref()) else {
                    return Ok(Some(i64::from(i32::MAX)));
                };
                let row = limit.value_row(ordinal, row);
                Ok(limit.array().is_valid(row).then(|| limits.value(row)))
            },
            trino,
            || {
                if field.data_type() == &DataType::Utf8View {
                    SplitOutput::view(field, selection.len(), host)
                } else {
                    Ok(SplitOutput::offsets(Some(field)))
                }
            },
            &mut |event| match event {
                Observation::Step => work.step(),
                Observation::OpaqueBoundary => work.flush(),
            },
        )?;
        let out = out.finish(&mut work)?;
        work.flush()?;
        SelectedValues::try_new_observed(
            selection,
            input.contract().result_type().data_type(),
            out,
            errors,
            || work.step(),
        )
    })();
    work.finish_result(result)
}
#[cfg(test)]
#[path = "string_split_tests.rs"]
mod tests;
