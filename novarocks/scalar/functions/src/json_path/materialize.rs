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

use super::PathScalarResult;
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::arrow_result_custody::retain_result_backing_direct;
use crate::json_sql::{add, reserve_vec, size};
use crate::json_sql_selected::{assemble_bytes, assemble_view};
use crate::kernel_control::internal;
use crate::opaque_memory::{OpaqueReservation, OpaqueRetainedCharge};
use crate::{
    AggregateStateAllocator, EvaluationCheckpoints, KernelEvaluationControl, KernelFailure,
    Selection,
};
use arrow_array::{ArrayRef, LargeBinaryArray, ListArray, builder::*};
use arrow_buffer::{BooleanBufferBuilder, Buffer, NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, FieldRef, TimeUnit};
use novarocks_scalar_types::{FunctionValueType, TemporalCarrier};
use std::sync::Arc;

type ResultCell = PathScalarResult<OpaqueReservation>;

pub fn materialize_path_results(
    target: &FunctionValueType,
    results: Vec<ResultCell>,
    host: &Arc<dyn AggregateStateAllocator>,
    control: &dyn KernelEvaluationControl,
) -> Result<ArrayRef, KernelFailure> {
    let mut work = EvaluationCheckpoints::new(control);
    let ty = target.data_type();
    if matches!(
        ty,
        DataType::Utf8View
            | DataType::BinaryView
            | DataType::Utf8
            | DataType::Binary
            | DataType::LargeBinary
    ) {
        let selection = Selection::all(results.len());
        let mut results = results.into_iter();
        let evaluate =
            |_, _, _: &mut crate::json_sql_selected::RowWork<'_, '_>| match results.next() {
                Some(ResultCell::Null) => Ok(None),
                Some(ResultCell::Text(value)) => Ok(Some(value)),
                _ => Err(internal("SQL/JSON result differs from its selected byte carrier").into()),
            };
        let values = if matches!(ty, DataType::Utf8View | DataType::BinaryView) {
            assemble_view(ty, selection, &[], false, host, &mut work, evaluate)?
        } else {
            let allocator = HostAggregateAllocator::try_new(Arc::clone(host))?;
            if ty == &DataType::LargeBinary {
                assemble_bytes::<i64, _>(
                    ty,
                    selection,
                    &[],
                    false,
                    &allocator,
                    host,
                    &mut work,
                    evaluate,
                )?
            } else {
                assemble_bytes::<i32, _>(
                    ty,
                    selection,
                    &[],
                    false,
                    &allocator,
                    host,
                    &mut work,
                    evaluate,
                )?
            }
        };
        work.finish()?;
        return Ok(Arc::clone(values.values()));
    }

    if let DataType::List(item) = ty {
        return materialize_items(item, results, host, work);
    }

    let len = results.len();
    let invalid_result = || internal("SQL/JSON result differs from its selected scalar carrier");
    let width = match ty {
        DataType::Boolean | DataType::Int8 => 1,
        DataType::Int16 => 2,
        DataType::Int32 | DataType::Float32 | DataType::Date32 => 4,
        DataType::Int64 | DataType::Float64 | DataType::Timestamp(TimeUnit::Microsecond, None) => 8,
        DataType::FixedSizeBinary(width) => {
            usize::try_from(*width).map_err(|_| invalid_result())?
        }
        DataType::Decimal128(_, _) => 16,
        _ => return Err(invalid_result()),
    };
    let bytes = len
        .checked_mul(width)
        .and_then(|n| n.checked_add(63))
        .map(|n| n / 64 * 64)
        .ok_or(KernelFailure::ResourceExhausted)?;
    work.flush()?;
    let charge = OpaqueRetainedCharge::try_new(Arc::clone(host))?;
    let mut grant = charge.reserve_operation(
        crate::scalar_output_resources::flat_arrow_output_peak(bytes, len)?,
    )?;
    macro_rules! build {
        ($builder:expr, $cell:pat => $value:expr) => {{
            let mut builder = $builder;
            for result in results {
                work.step()?;
                match result {
                    ResultCell::Null => builder.append_null(),
                    $cell => builder.append_value($value),
                    _ => return Err(invalid_result()),
                }
            }
            Arc::new(builder.finish())
        }};
    }
    let temporal = |value: novarocks_scalar_types::TemporalValue| {
        let temporal = target.value_type().temporal().ok_or_else(invalid_result)?;
        value.to_carrier(temporal).map_err(|_| invalid_result())
    };
    let array: ArrayRef = match ty {
        DataType::Boolean => build!(BooleanBuilder::with_capacity(len), ResultCell::Bool(x) => x),
        DataType::Int8 => {
            build!(Int8Builder::with_capacity(len), ResultCell::Integer(x) => i8::try_from(x).map_err(|_| invalid_result())?)
        }
        DataType::Int16 => {
            build!(Int16Builder::with_capacity(len), ResultCell::Integer(x) => i16::try_from(x).map_err(|_| invalid_result())?)
        }
        DataType::Int32 => {
            build!(Int32Builder::with_capacity(len), ResultCell::Integer(x) => i32::try_from(x).map_err(|_| invalid_result())?)
        }
        DataType::Int64 if target.value_type().temporal().is_some() => {
            build!(Int64Builder::with_capacity(len), ResultCell::Temporal(x) => match temporal(x)? {
                TemporalCarrier::I64(x) => x,
                _ => return Err(invalid_result()),
            })
        }
        DataType::Int64 => build!(Int64Builder::with_capacity(len), ResultCell::Integer(x) => x),
        DataType::Date32 => build!(Date32Builder::with_capacity(len), ResultCell::Date(x) => x),
        DataType::Float32 => {
            build!(Float32Builder::with_capacity(len), ResultCell::Float(x) => x as f32)
        }
        DataType::Float64 => build!(Float64Builder::with_capacity(len), ResultCell::Float(x) => x),
        DataType::Decimal128(_, _) => {
            build!(Decimal128Builder::with_capacity(len).with_data_type(ty.clone()), ResultCell::Decimal(x) => x)
        }
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            build!(TimestampMicrosecondBuilder::with_capacity(len), ResultCell::Temporal(x) => match temporal(x)? {
                TemporalCarrier::TimestampMicros(x) => x,
                _ => return Err(invalid_result()),
            })
        }
        DataType::FixedSizeBinary(width) => {
            let mut builder = FixedSizeBinaryBuilder::with_capacity(len, *width);
            for result in results {
                work.step()?;
                let result = match result {
                    ResultCell::Null => {
                        builder.append_null();
                        continue;
                    }
                    ResultCell::Temporal(x) => match temporal(x)? {
                        TemporalCarrier::ZonedTime(x) => builder.append_value(x),
                        TemporalCarrier::Wide(x) => builder.append_value(x),
                        TemporalCarrier::ZonedTimestamp(x) => builder.append_value(x),
                        _ => return Err(invalid_result()),
                    },
                    _ => return Err(invalid_result()),
                };
                result.map_err(|_| invalid_result())?;
            }
            Arc::new(builder.finish())
        }
        _ => return Err(invalid_result()),
    };
    let allocator = HostAggregateAllocator::try_new(Arc::clone(host))?;
    let output = retain_result_backing_direct(array, charge, &mut grant, allocator, &mut work)?;
    work.finish()?;
    Ok(output.values)
}

/// Assemble the selected rows' JSON items into one array column. The sizes
/// are known, so every buffer is allocated once under the same reservation.
fn materialize_items(
    item: &FieldRef,
    results: Vec<ResultCell>,
    host: &Arc<dyn AggregateStateAllocator>,
    mut work: EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    let invalid_result = || internal("SQL/JSON items differ from their array carrier");
    let exhausted = |_| KernelFailure::ResourceExhausted;
    if item.data_type() != &DataType::LargeBinary {
        return Err(invalid_result());
    }
    let mut count = 0usize;
    let mut payload_bytes = 0usize;
    for result in &results {
        work.step()?;
        match result {
            ResultCell::Null => {}
            ResultCell::Items(items) => {
                count = add(count, items.values().len())?;
                for value in items.values() {
                    work.step()?;
                    payload_bytes = add(payload_bytes, value.as_bytes().len())?;
                }
            }
            _ => return Err(invalid_result()),
        }
    }
    i32::try_from(count).map_err(exhausted)?;
    i64::try_from(payload_bytes).map_err(exhausted)?;

    let rows = results.len();
    let buffers = add(
        payload_bytes,
        add(size::<i64>(add(count, 1)?)?, size::<i32>(add(rows, 1)?)?)?,
    )?;
    let peak = add(
        crate::scalar_output_resources::flat_arrow_output_peak(buffers, rows)?,
        crate::arrow_result_custody::custody_type_metadata_upper_bound(1)?,
    )?;
    work.flush()?;
    let charge = OpaqueRetainedCharge::try_new(Arc::clone(host))?;
    let mut grant = charge.reserve_operation(peak)?;
    let mut payload = reserve_vec::<u8>(payload_bytes)?;
    let mut item_offsets = reserve_vec::<i64>(add(count, 1)?)?;
    let mut row_offsets = reserve_vec::<i32>(add(rows, 1)?)?;
    let mut validity = BooleanBufferBuilder::new(rows);
    item_offsets.push(0);
    row_offsets.push(0);
    for result in &results {
        work.step()?;
        if let ResultCell::Items(items) = result {
            for value in items.values() {
                for chunk in value.as_bytes().chunks(1024) {
                    work.step()?;
                    payload.extend_from_slice(chunk);
                }
                item_offsets.push(payload.len() as i64);
            }
            validity.append(true);
        } else {
            validity.append(false);
        }
        row_offsets.push((item_offsets.len() - 1) as i32);
    }
    work.flush()?;
    let values = LargeBinaryArray::try_new(
        OffsetBuffer::new(item_offsets.into()),
        Buffer::from(payload),
        None,
    )
    .map_err(|_| invalid_result())?;
    let nulls = Some(NullBuffer::new(validity.finish())).filter(|nulls| nulls.null_count() != 0);
    let array = ListArray::try_new(
        Arc::clone(item),
        OffsetBuffer::new(row_offsets.into()),
        Arc::new(values),
        nulls,
    )
    .map_err(|_| invalid_result())?;
    let allocator = HostAggregateAllocator::try_new(Arc::clone(host))?;
    let output =
        retain_result_backing_direct(Arc::new(array), charge, &mut grant, allocator, &mut work)?;
    work.finish()?;
    Ok(output.values)
}
