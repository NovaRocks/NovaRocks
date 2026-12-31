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

use crate::kernel_control::internal;
use crate::kernel_input::EvaluationCheckpoints;
use crate::temporal_cast::Type;
use crate::temporal_output::TemporalOutputBuilder;
use crate::*;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Decimal256Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, PrimitiveArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, types::*,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, i256};
use arrow_schema::{DataType, TimeUnit};
use novarocks_scalar_types::{TemporalType, TemporalValue};
use novarocks_value_arrays::decode::PreparedTemporalArray;
use std::{alloc::Layout, cmp::Ordering, sync::Arc};
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExtremaOperation {
    Min,
    Max,
}
#[derive(Clone, Copy, Debug)]
pub enum ExtremaValue {
    Bool(bool),
    I64(i64),
    F64(f64),
    I128(i128),
    I256(i256),
    Bytes16([u8; 16]),
    Temporal(TemporalValue),
}
pub fn class(array: &dyn Array, binding: &FunctionValueType) -> bool {
    if let Some(declaration) = binding.value_type().temporal() {
        return PreparedTemporalArray::bind(declaration, array, binding.nullable()).is_ok();
    }
    match array.data_type() {
        DataType::Boolean => array.as_any().is::<BooleanArray>(),
        DataType::Int8 => array.as_any().is::<Int8Array>(),
        DataType::Int16 => array.as_any().is::<Int16Array>(),
        DataType::Int32 => array.as_any().is::<Int32Array>(),
        DataType::Int64 => array.as_any().is::<Int64Array>(),
        DataType::Float32 => array.as_any().is::<Float32Array>(),
        DataType::Float64 => array.as_any().is::<Float64Array>(),
        DataType::Date32 => array.as_any().is::<Date32Array>(),
        DataType::Timestamp(TimeUnit::Second, _) => array.as_any().is::<TimestampSecondArray>(),
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            array.as_any().is::<TimestampMillisecondArray>()
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            array.as_any().is::<TimestampMicrosecondArray>()
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            array.as_any().is::<TimestampNanosecondArray>()
        }
        DataType::Decimal128(..) => array.as_any().is::<Decimal128Array>(),
        DataType::Decimal256(..) => array.as_any().is::<Decimal256Array>(),
        DataType::FixedSizeBinary(16) => array.as_any().is::<FixedSizeBinaryArray>(),
        _ => false,
    }
}
pub fn read(
    array: &dyn Array,
    row: usize,
    binding: &FunctionValueType,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<ExtremaValue>, KernelFailure> {
    if let Some(declaration) = binding.value_type().temporal() {
        let source = PreparedTemporalArray::bind(declaration, array, binding.nullable())
            .map_err(|_| internal("MIN/MAX temporal carrier differs from its exact binding"))?;
        work.step()?;
        let value = source
            .value(row)
            .map_err(|_| internal("MIN/MAX selected temporal value violates its binding"))?;
        work.step()?;
        return Ok(value.map(ExtremaValue::Temporal));
    }
    let concrete = class(array, binding);
    work.step()?;
    if !concrete {
        return Err(internal(
            "MIN/MAX selected carrier has a foreign concrete array class",
        ));
    }
    let within = row < array.len();
    work.step()?;
    if !within {
        return Err(internal(
            "MIN/MAX selected address is outside its original carrier",
        ));
    }
    let null = array.is_null(row);
    work.step()?;
    if null {
        return Ok(None);
    }
    macro_rules! primitive {
        ($array:ty, $variant:ident, $convert:expr) => {{
            let array = array
                .as_any()
                .downcast_ref::<$array>()
                .ok_or_else(|| internal("MIN/MAX carrier class changed"))?;
            ExtremaValue::$variant(($convert)(array.value(row)))
        }};
    }
    let value = match array.data_type() {
        DataType::Boolean => primitive!(BooleanArray, Bool, |v| v),
        DataType::Int8 => primitive!(Int8Array, I64, |v| v as i64),
        DataType::Int16 => primitive!(Int16Array, I64, |v| v as i64),
        DataType::Int32 => primitive!(Int32Array, I64, |v| v as i64),
        DataType::Int64 => primitive!(Int64Array, I64, |v| v),
        DataType::Float32 => primitive!(Float32Array, F64, |v| v as f64),
        DataType::Float64 => primitive!(Float64Array, F64, |v| v),
        DataType::Date32 => primitive!(Date32Array, I64, |v| v as i64),
        DataType::Timestamp(TimeUnit::Second, _) => primitive!(TimestampSecondArray, I64, |v| v),
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            primitive!(TimestampMillisecondArray, I64, |v| v)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            primitive!(TimestampMicrosecondArray, I64, |v| v)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            primitive!(TimestampNanosecondArray, I64, |v| v)
        }
        DataType::Decimal128(..) => primitive!(Decimal128Array, I128, |v| v),
        DataType::Decimal256(..) => primitive!(Decimal256Array, I256, |v| v),
        DataType::FixedSizeBinary(16) => {
            let array = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| internal("MIN/MAX FSB carrier class changed"))?;
            let bytes: [u8; 16] = array
                .value(row)
                .try_into()
                .map_err(|_| internal("MIN/MAX fixed byte value width differs"))?;
            match binding.logical_type() {
                ValueLogicalType::LargeInt => ExtremaValue::I128(i128::from_be_bytes(bytes)),
                ValueLogicalType::Uuid | ValueLogicalType::IpAddress => {
                    ExtremaValue::Bytes16(bytes)
                }
                _ => {
                    return Err(internal(
                        "MIN/MAX fixed byte carrier has no supported domain",
                    ));
                }
            }
        }
        _ => return Err(internal("MIN/MAX prepared carrier is unsupported")),
    };
    work.step()?;
    Ok(Some(value))
}
pub fn compare_extrema(
    candidate: ExtremaValue,
    current: ExtremaValue,
    operation: ExtremaOperation,
    temporal: Option<TemporalType>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Ordering, KernelFailure> {
    Ok(match (current, candidate) {
        (ExtremaValue::Bool(a), ExtremaValue::Bool(b)) => b.cmp(&a),
        (ExtremaValue::I64(a), ExtremaValue::I64(b)) => b.cmp(&a),
        (ExtremaValue::F64(a), ExtremaValue::F64(b)) => {
            use crate::aggregate_scalar::ExtremaDirection;
            let direction = match operation {
                ExtremaOperation::Min => ExtremaDirection::Minimum,
                ExtremaOperation::Max => ExtremaDirection::Maximum,
            };
            direction.compare_float(b, a)
        }
        (ExtremaValue::I128(a), ExtremaValue::I128(b)) => b.cmp(&a),
        (ExtremaValue::I256(a), ExtremaValue::I256(b)) => b.cmp(&a),
        (ExtremaValue::Bytes16(a), ExtremaValue::Bytes16(b)) => b.cmp(&a),
        (ExtremaValue::Temporal(a), ExtremaValue::Temporal(b)) => {
            let declaration =
                temporal.ok_or_else(|| internal("MIN/MAX temporal state has no declaration"))?;
            let key = |value: TemporalValue| {
                value
                    .relation_key(declaration)
                    .map_err(|_| internal("MIN/MAX temporal state violates its declared ordering"))
            };
            key(b)?.cmp(&key(a)?)
        }
        _ => {
            work.step()?;
            return Err(internal(
                "MIN/MAX state value differs from its selected carrier",
            ));
        }
    })
}

pub fn bitmap_bytes(rows: usize) -> Result<usize, KernelFailure> {
    rows.checked_add(7)
        .map(|n| n / 8)
        .ok_or(KernelFailure::ResourceExhausted)
}
pub fn output_capacity(rows: usize, width: usize) -> Result<usize, KernelFailure> {
    let bitmap = bitmap_bytes(rows)?;
    Layout::array::<u8>(bitmap).map_err(|_| KernelFailure::ResourceExhausted)?;
    Layout::from_size_align(
        rows.checked_mul(width)
            .ok_or(KernelFailure::ResourceExhausted)?,
        width,
    )
    .map_err(|_| KernelFailure::ResourceExhausted)?;
    Ok(bitmap)
}
fn reserve<T>(len: usize, work: &mut EvaluationCheckpoints<'_>) -> Result<Vec<T>, KernelFailure> {
    Layout::array::<T>(len).map_err(|_| KernelFailure::ResourceExhausted)?;
    work.flush()?;
    let mut result = Vec::new();
    result
        .try_reserve_exact(len)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    work.flush()?;
    Ok(result)
}
fn validity(bytes: usize, work: &mut EvaluationCheckpoints<'_>) -> Result<Vec<u8>, KernelFailure> {
    let mut bitmap = reserve(bytes, work)?;
    for _ in 0..bytes {
        bitmap.push(0);
        work.step()?;
    }
    Ok(bitmap)
}
fn nulls(validity: Vec<u8>, rows: usize) -> NullBuffer {
    NullBuffer::new(BooleanBuffer::new(Buffer::from(validity), 0, rows))
}
fn build_primitive<
    'a,
    T: ArrowPrimitiveType,
    I: ExactSizeIterator<Item = &'a Option<ExtremaValue>>,
>(
    states: I,
    ty: &DataType,
    work: &mut EvaluationCheckpoints<'_>,
    convert: impl Fn(ExtremaValue) -> Result<T::Native, KernelFailure>,
) -> Result<ArrayRef, KernelFailure> {
    let rows = states.len();
    let bytes = output_capacity(rows, size_of::<T::Native>())?;
    let mut values = reserve::<T::Native>(rows, work)?;
    let mut valid = validity(bytes, work)?;
    for state in states {
        let within = values.len() < rows;
        work.step()?;
        if !within {
            return Err(internal(
                "MIN/MAX emission iterator exceeds admitted extent",
            ));
        }
        let row = values.len();
        let value = if let Some(value) = state {
            valid[row / 8] |= 1 << (row % 8);
            convert(*value)?
        } else {
            T::Native::default()
        };
        values.push(value);
        work.step()?;
    }
    let exact = values.len() == rows;
    work.step()?;
    if !exact {
        return Err(internal(
            "MIN/MAX emission iterator changed its exact extent",
        ));
    }
    work.flush()?;
    let array = PrimitiveArray::<T>::new(values.into(), Some(nulls(valid, rows)))
        .with_data_type(ty.clone());
    let array = Arc::new(array) as ArrayRef;
    work.flush()?;
    Ok(array)
}
fn build_temporal<'a, I: ExactSizeIterator<Item = &'a Option<ExtremaValue>>>(
    states: I,
    declaration: TemporalType,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    let rows = states.len();
    work.flush()?;
    let mut output = TemporalOutputBuilder::new(Type::Temporal(declaration), rows)?;
    work.flush()?;
    let mut emitted = 0;
    for state in states {
        work.step()?;
        if emitted == rows {
            return Err(internal(
                "MIN/MAX emission iterator exceeds admitted extent",
            ));
        }
        match state {
            None => output.null(),
            Some(ExtremaValue::Temporal(value)) => output.temporal(declaration, *value)?,
            Some(_) => return Err(internal("MIN/MAX output lacks its exact temporal state")),
        }
        emitted += 1;
    }
    if emitted != rows {
        return Err(internal(
            "MIN/MAX emission iterator changed its exact extent",
        ));
    }
    work.flush()?;
    let array = output.finish();
    work.flush()?;
    Ok(array)
}

pub fn build<'a, I: ExactSizeIterator<Item = &'a Option<ExtremaValue>>>(
    states: I,
    binding: &FunctionValueType,
    control: &dyn KernelEvaluationControl,
) -> Result<ArrayRef, KernelFailure> {
    observed(control, |work| {
        if let Some(declaration) = binding.value_type().temporal() {
            return build_temporal(states, declaration, work);
        }
        let ty = binding.data_type();
        macro_rules! integer {
            ($t:ty, $native:ty) => {
                build_primitive::<$t, _>(states, ty, work, |v| match v {
                    ExtremaValue::I64(v) => <$native>::try_from(v).map_err(|_| {
                        internal("MIN/MAX inline integer cannot fit exact output width")
                    }),
                    _ => Err(internal("MIN/MAX integer state differs from exact output")),
                })
            };
        }
        macro_rules! float {
            ($t:ty, $native:ty) => {
                build_primitive::<$t, _>(states, ty, work, |v| match v {
                    ExtremaValue::F64(v) => Ok(v as $native),
                    _ => Err(internal("MIN/MAX float state differs from exact output")),
                })
            };
        }
        match ty {
            DataType::Int8 => integer!(Int8Type, i8),
            DataType::Int16 => integer!(Int16Type, i16),
            DataType::Int32 => integer!(Int32Type, i32),
            DataType::Int64 => integer!(Int64Type, i64),
            DataType::Float32 => float!(Float32Type, f32),
            DataType::Float64 => float!(Float64Type, f64),
            DataType::Date32 => integer!(Date32Type, i32),
            DataType::Timestamp(TimeUnit::Second, _) => integer!(TimestampSecondType, i64),
            DataType::Timestamp(TimeUnit::Millisecond, _) => {
                integer!(TimestampMillisecondType, i64)
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                integer!(TimestampMicrosecondType, i64)
            }
            DataType::Timestamp(TimeUnit::Nanosecond, _) => integer!(TimestampNanosecondType, i64),
            DataType::Decimal128(..) => {
                build_primitive::<Decimal128Type, _>(states, ty, work, |v| match v {
                    ExtremaValue::I128(v) => Ok(v),
                    _ => Err(internal("MIN/MAX decimal state differs from exact output")),
                })
            }
            DataType::Decimal256(..) => {
                build_primitive::<Decimal256Type, _>(states, ty, work, |v| match v {
                    ExtremaValue::I256(v) => Ok(v),
                    _ => Err(internal("MIN/MAX decimal state differs from exact output")),
                })
            }
            DataType::Boolean => build_bits(states, work),
            DataType::FixedSizeBinary(16) => {
                build_fixed_bytes(states, binding.logical_type(), work)
            }
            _ => Err(internal("MIN/MAX output carrier is not implemented")),
        }
    })
}
fn build_bits<'a, I: ExactSizeIterator<Item = &'a Option<ExtremaValue>>>(
    states: I,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    let rows = states.len();
    let bytes = bitmap_bytes(rows)?;
    // Admit both independent bitmaps before the first reserve.
    Layout::array::<u8>(bytes).map_err(|_| KernelFailure::ResourceExhausted)?;
    let mut values = validity(bytes, work)?;
    let mut valid = validity(bytes, work)?;
    let mut count = 0;
    for state in states {
        let within = count < rows;
        work.step()?;
        if !within {
            return Err(internal(
                "MIN/MAX emission iterator exceeds admitted extent",
            ));
        }
        if let Some(value) = state {
            let ExtremaValue::Bool(value) = value else {
                return Err(internal("MIN/MAX boolean state differs from exact output"));
            };
            valid[count / 8] |= 1 << (count % 8);
            if *value {
                values[count / 8] |= 1 << (count % 8);
            }
        }
        count += 1;
        work.step()?;
    }
    let exact = count == rows;
    work.step()?;
    if !exact {
        return Err(internal(
            "MIN/MAX emission iterator changed its exact extent",
        ));
    }
    work.flush()?;
    let output = Arc::new(BooleanArray::new(
        BooleanBuffer::new(Buffer::from(values), 0, rows),
        Some(nulls(valid, rows)),
    )) as ArrayRef;
    work.flush()?;
    Ok(output)
}
fn build_fixed_bytes<'a, I: ExactSizeIterator<Item = &'a Option<ExtremaValue>>>(
    states: I,
    domain: ValueLogicalType,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<ArrayRef, KernelFailure> {
    let rows = states.len();
    let bitmap = output_capacity(rows, 16)?;
    let count = rows
        .checked_mul(16)
        .ok_or(KernelFailure::ResourceExhausted)?;
    let mut values = reserve::<u8>(count, work)?;
    let mut valid = validity(bitmap, work)?;
    let mut emitted = 0;
    for state in states {
        let within = emitted < rows;
        work.step()?;
        if !within {
            return Err(internal(
                "MIN/MAX emission iterator exceeds admitted extent",
            ));
        }
        let bytes = if let Some(value) = state {
            let bytes = match (domain, value) {
                (ValueLogicalType::LargeInt, ExtremaValue::I128(value)) => value.to_be_bytes(),
                (
                    ValueLogicalType::Uuid | ValueLogicalType::IpAddress,
                    ExtremaValue::Bytes16(value),
                ) => *value,
                _ => {
                    return Err(internal(
                        "MIN/MAX fixed byte state differs from exact output",
                    ));
                }
            };
            valid[emitted / 8] |= 1 << (emitted % 8);
            bytes
        } else {
            [0; 16]
        };
        values.extend_from_slice(&bytes);
        emitted += 1;
        work.step()?;
    }
    let exact = emitted == rows;
    work.step()?;
    if !exact {
        return Err(internal(
            "MIN/MAX emission iterator changed its exact extent",
        ));
    }
    work.flush()?;
    let output = FixedSizeBinaryArray::try_new(16, Buffer::from(values), Some(nulls(valid, rows)))
        .map_err(|_| internal("MIN/MAX fixed byte output shape differs"))?;
    let output = Arc::new(output) as ArrayRef;
    work.flush()?;
    Ok(output)
}

pub fn observed<T>(
    control: &dyn KernelEvaluationControl,
    f: impl FnOnce(&mut EvaluationCheckpoints<'_>) -> Result<T, KernelFailure>,
) -> Result<T, KernelFailure> {
    control.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(control);
    let result = f(&mut work);
    if result.as_ref().is_err_and(KernelFailure::is_interruption) {
        return result;
    }
    work.finish()?;
    result
}

/// A group owns exactly one selected value. The payload drops before its
/// charge. A failed replacement leaves the previous winner intact.
pub struct CompositeWinner {
    value: Option<ArrayRef>,
    charge: crate::opaque_memory::OpaqueRetainedCharge,
}

impl CompositeWinner {
    pub fn new(allocator: Arc<dyn AggregateStateAllocator>) -> Result<Self, KernelFailure> {
        Ok(Self {
            value: None,
            charge: crate::opaque_memory::OpaqueRetainedCharge::try_new(allocator)?,
        })
    }

    pub fn retained_bytes(&self) -> usize {
        self.charge.bytes()
    }

    pub fn consider(
        &mut self,
        candidate: (&dyn Array, usize),
        order: &ExtremaOrder,
        operation: ExtremaOperation,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        use crate::aggregate_scalar::ExtremaDirection;
        use crate::selected_copy::{CopyConstructionError, CopyIndexView};
        use novarocks_scalar_types::{ValueSchemaCreation, ValueTypeStorageLifetime};

        observed(control, |work| {
            let (array, row) = candidate;
            work.step()?;
            if row >= array.len() {
                return Err(internal("composite MIN/MAX address is out of bounds"));
            }
            if array.is_null(row) {
                return Ok(());
            }
            let (direction, wins) = match operation {
                ExtremaOperation::Min => (ExtremaDirection::Minimum, Ordering::Less),
                ExtremaOperation::Max => (ExtremaDirection::Maximum, Ordering::Greater),
            };
            if let Some(current) = &self.value
                && order.compare(candidate, (current.as_ref(), 0), direction, work)? != wins
            {
                return Ok(());
            }

            // Take a complete row, including its validity and all reachable
            // children. Slicing here would pin an entire input batch per group.
            work.flush()?;
            let indices = arrow_array::UInt64Array::from(vec![row as u64]);
            let mut scratch = Vec::new();
            let mut peak = None;
            let mut request = |layout: Layout| {
                scratch
                    .try_reserve(1)
                    .map_err(|_| KernelFailure::ResourceExhausted)?;
                scratch.push(self.charge.reserve_operation(layout.size())?);
                Ok(())
            };
            let mut opaque = |bytes| {
                peak = Some(self.charge.reserve_operation(bytes)?);
                Ok(())
            };
            let mut creation = ValueSchemaCreation::new(
                ValueTypeStorageLifetime::pure(),
                &mut request,
                &mut opaque,
            );
            crate::selected_copy::preflight_take_construction(
                array,
                CopyIndexView::UInt64(&indices),
                &mut creation,
                control,
            )
            .map_err(|error| match error {
                CopyConstructionError::Copy(error) => error.into_kernel(),
                CopyConstructionError::Creator(error) => error,
                CopyConstructionError::Resource(_) => KernelFailure::ResourceExhausted,
            })?;
            let mut peak = peak.ok_or_else(|| internal("MIN/MAX take has no operation peak"))?;
            work.flush()?;
            let selected = arrow_select::take::take(array, &indices, None).map_err(|cause| {
                crate::control_values::AssemblyFailure::arrow("composite MIN/MAX take", cause)
                    .into_kernel()
            })?;
            work.flush()?;
            self.charge
                .reconcile_under_reservation(selected.get_array_memory_size(), &mut peak)?;
            self.value = Some(selected);
            Ok(())
        })
    }

    pub fn emit(
        states: &[&Self],
        ty: &FunctionValueType,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure> {
        use crate::selected_copy::{ExtendSegment, preflight_extend_multi};
        observed(control, |work| {
            if states.is_empty() {
                return Ok(arrow_array::new_empty_array(ty.data_type()));
            }
            let null = arrow_array::new_null_array(ty.data_type(), 1);
            let mut sources = reserve(states.len(), work)?;
            let mut segments = reserve(states.len(), work)?;
            for (source, state) in states.iter().enumerate() {
                work.step()?;
                sources.push(state.value.as_ref().unwrap_or(&null).as_ref());
                segments.push(ExtendSegment {
                    source,
                    start: 0,
                    len: 1,
                    repeats: 1,
                    nulls: 0,
                });
            }
            preflight_extend_multi(&sources, &segments, states.len(), |boundary| {
                if boundary { work.flush() } else { work.step() }
            })
            .map_err(crate::selected_copy::CopyError::into_kernel)?;
            let mut data = reserve(states.len(), work)?;
            for array in sources {
                work.flush()?;
                data.push(array.to_data());
            }
            let mut refs = reserve(states.len(), work)?;
            for source in &data {
                work.step()?;
                refs.push(source);
            }
            work.flush()?;
            let mut output = arrow_data::transform::MutableArrayData::new(refs, true, states.len());
            for source in 0..states.len() {
                work.flush()?;
                output.try_extend(source, 0, 1).map_err(|cause| {
                    crate::control_values::AssemblyFailure::arrow(
                        "composite MIN/MAX emission",
                        cause,
                    )
                    .into_kernel()
                })?;
            }
            work.flush()?;
            Ok(arrow_array::make_array(output.freeze()))
        })
    }
}
