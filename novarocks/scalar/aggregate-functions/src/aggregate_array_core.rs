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
//! Original ARRAY aggregate computation, scalar output author and row-state codec.
use super::aggregate_array_source_failure as failure;
use allocator_api2::{boxed::Box as HostBox, vec::Vec as ScalarVec};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, ListArray, MapArray, NullArray, StructArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer};
use arrow_schema::{DataType, Field, Fields, TimeUnit};
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::aggregate_scalar::{
    checked_list_output_offset, checked_map_output_offset,
};
use novarocks_functions::json_canonical::{JsonCanonicalKey, normalize_json_key_in};
use novarocks_functions::{KernelEvaluationControl, KernelFailure};
use novarocks_functions::{
    aggregate_scalar::{
        RetainedOrder, ScalarWork, StateRows, TrackedAggScalarValue, aggregate_vec_with_capacity,
        build_tracked_scalar_array, tracked_scalar_from_typed_array, tracked_scalar_heap_capacity,
    },
    kernel_input::EvaluationCheckpoints,
    largeint,
};
use novarocks_scalar_types::ValueTypeRef;
use std::{
    cmp::Ordering,
    hash::{DefaultHasher, Hasher},
    sync::Arc,
};

mod seen;
pub(super) use seen::{BoundValues, DistinctValues};
use seen::{Occurrence, SeenValues};

type Scalar = TrackedAggScalarValue<HostAggregateAllocator>;
type Rows = StateRows<Option<Scalar>, HostAggregateAllocator>;
type Row<'s> = &'s [Option<Scalar>];

#[derive(Clone, Copy, Debug)]
pub(super) struct ArrayAggConfig<'a> {
    /// The argument as the call declares it. Carriers alone do not tell TIME
    /// from BIGINT, or one timestamp precision from another.
    pub(super) declaration: &'a ValueTypeRef,
    pub(super) ordering: &'a [RetainedOrder],
    pub(super) output_type: &'a DataType,
    pub(super) intermediate_type: Option<&'a DataType>,
}

pub(super) struct PreparedAggregateJsonKey {
    pub(super) hash: u64,
    key: JsonCanonicalKey,
}

impl PreparedAggregateJsonKey {
    pub(super) fn prepare(
        value: &[u8],
        allocator: &HostAggregateAllocator,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        let key = normalize_json_key_in(value, allocator.clone(), control)?;
        let mut hasher = DefaultHasher::new();
        for block in key.as_bytes().chunks(4096) {
            control.checkpoint(1)?;
            hasher.write(block);
        }
        Ok(Self {
            hash: hasher.finish(),
            key,
        })
    }

    pub(super) fn equals(
        &self,
        other: &Self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<bool, KernelFailure> {
        if self.hash != other.hash {
            return Ok(false);
        }
        self.key.equals_observed(&other.key, control)
    }

    pub(super) fn retained_bytes(&self) -> usize {
        self.key.retained_bytes()
    }
}
#[derive(Debug)]
pub(super) struct ArrayAggState {
    pub(super) allocator: HostAggregateAllocator,
    rows: Rows,
    row_backing_bytes: usize,
    // Only an ordinary DISTINCT group pays for an index.
    seen: Option<HostBox<SeenValues, HostAggregateAllocator>>,
}
impl ArrayAggState {
    pub(super) fn new(allocator: HostAggregateAllocator) -> Self {
        Self {
            rows: StateRows::new(allocator.clone()),
            allocator,
            row_backing_bytes: 0,
            seen: None,
        }
    }
    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.rows.is_empty() && self.seen.is_none()
    }
    pub(super) fn retained_bytes(&self) -> usize {
        self.rows.retained_bytes()
            + self.row_backing_bytes
            + self
                .seen
                .as_ref()
                .map_or(0, |seen| size_of::<SeenValues>() + seen.retained_bytes())
    }
    /// `None` skips an input equal to a row this group already holds.
    fn admit(
        &mut self,
        input: &BoundValues<'_>,
        row: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Option<Occurrence>, KernelFailure> {
        let seen = match &mut self.seen {
            Some(seen) => seen,
            slot => {
                work.flush()?;
                let allocator = &self.allocator;
                let seen = SeenValues::new(allocator.clone());
                slot.insert(
                    HostBox::try_new_in(seen, allocator.clone())
                        .map_err(|_| allocator.take_failure())?,
                )
            }
        };
        seen.admit(input, row, &self.rows, work)
    }
    fn record(&mut self, occurrence: Occurrence) {
        let seen = self.seen.as_mut().expect("admission created the index");
        seen.record(occurrence, self.rows.len() - 1);
    }
    fn note_row_backing(
        &mut self,
        row: &[Option<Scalar>],
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), KernelFailure> {
        let mut retained = 0_usize;
        for value in row.iter().flatten() {
            work.step()?;
            retained = retained
                .checked_add(tracked_scalar_heap_capacity(value, work)?)
                .ok_or(novarocks_functions::KernelFailure::ResourceExhausted)?;
        }
        self.row_backing_bytes = self
            .row_backing_bytes
            .checked_add(retained)
            .ok_or(novarocks_functions::KernelFailure::ResourceExhausted)?;
        Ok(())
    }
    pub(super) fn clear(&mut self) {
        self.row_backing_bytes = 0;
        self.seen = None;
        self.rows = StateRows::new(self.allocator.clone());
    }
    fn push_row(
        &mut self,
        row: ScalarVec<Option<Scalar>, HostAggregateAllocator>,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), KernelFailure> {
        work.flush()?;
        self.note_row_backing(&row, work)?;
        self.rows.append(row.into_iter())?;
        Ok(())
    }
}
fn sort_rows(
    rows: &mut [Row<'_>],
    ordering: &[RetainedOrder],
    work: &mut ScalarWork<'_, '_>,
) -> Result<(), KernelFailure> {
    if ordering.is_empty() {
        return Ok(());
    }
    work.flush()?;
    let mut error: Option<KernelFailure> = None;
    rows.sort_by(|left, right| {
        if error.is_some() {
            return Ordering::Equal;
        }
        for (index, key) in ordering.iter().enumerate() {
            match key.compare(&left[index + 1], &right[index + 1], work) {
                Ok(Ordering::Equal) => continue,
                Ok(ord) => return ord,
                Err(err) => {
                    error = Some(err);
                    return Ordering::Equal;
                }
            }
        }
        Ordering::Equal
    });
    if let Some(err) = error {
        return Err(err);
    }
    work.flush()?;
    Ok(())
}

// DISTINCT chose its representatives while reading. Equal values are peers
// here, so sorting them again could not prefer a different one.
fn ordered_rows<'s>(
    ordering: &[RetainedOrder],
    state: &'s ArrayAggState,
    work: &mut ScalarWork<'_, '_>,
) -> Result<Vec<Row<'s>>, KernelFailure> {
    let mut rows = Vec::with_capacity(state.rows.len());
    for row in state.rows.iter() {
        work.step()?;
        rows.push(row);
    }
    sort_rows(&mut rows, ordering, work)?;
    Ok(rows)
}

fn reconcile_field_to_field(
    expected: &Arc<Field>,
    actual: &Arc<Field>,
    context: &str,
    work: &mut ScalarWork<'_, '_>,
) -> Result<Arc<Field>, KernelFailure> {
    work.step()?;
    work.flush()?;
    let result = (|| {
        let data_type =
            reconcile_data_type(expected.data_type(), actual.data_type(), context, work)?;
        let nullable = if expected.is_nullable() == actual.is_nullable() {
            expected.is_nullable()
        } else {
            actual.is_nullable()
        };
        if &data_type == expected.data_type() && nullable == expected.is_nullable() {
            Ok(expected.clone())
        } else {
            Ok(Arc::new(Field::new(expected.name(), data_type, nullable)))
        }
    })();
    work.flush()?;
    result
}

fn reconcile_field_to_data_type(
    expected: &Arc<Field>,
    actual: &DataType,
    context: &str,
    work: &mut ScalarWork<'_, '_>,
) -> Result<Arc<Field>, KernelFailure> {
    work.step()?;
    work.flush()?;
    let result = (|| {
        let data_type = reconcile_data_type(expected.data_type(), actual, context, work)?;
        if &data_type == expected.data_type() {
            Ok(expected.clone())
        } else {
            Ok(Arc::new(Field::new(
                expected.name(),
                data_type,
                expected.is_nullable(),
            )))
        }
    })();
    work.flush()?;
    result
}

fn reconcile_data_type(
    expected: &DataType,
    actual: &DataType,
    context: &str,
    work: &mut ScalarWork<'_, '_>,
) -> Result<DataType, KernelFailure> {
    work.step()?;
    work.flush()?;
    let result = (|| {
        if expected == actual {
            return Ok(expected.clone());
        }
        match (expected, actual) {
            (DataType::Map(_, expected_ordered), DataType::Map(_, actual_ordered))
                if expected_ordered == actual_ordered =>
            {
                Ok(actual.clone())
            }
            (DataType::List(expected_item), DataType::List(actual_item)) => Ok(DataType::List(
                reconcile_field_to_field(expected_item, actual_item, context, work)?,
            )),
            (DataType::Struct(expected_fields), DataType::Struct(actual_fields))
                if expected_fields.len() == actual_fields.len() =>
            {
                let fields = expected_fields
                    .iter()
                    .zip(actual_fields.iter())
                    .map(|(expected_field, actual_field)| {
                        work.step()?;
                        reconcile_field_to_field(expected_field, actual_field, context, work)
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(DataType::Struct(Fields::from(fields)))
            }
            _ => Err(failure::contract(format_args!(
                "{context} type mismatch: expected {:?}, got {:?}",
                expected, actual
            ))),
        }
    })();
    work.flush()?;
    result
}

fn reconcile_fields_for_columns(
    expected_fields: &Fields,
    columns: &[ArrayRef],
    context: &str,
    work: &mut ScalarWork<'_, '_>,
) -> Result<Fields, KernelFailure> {
    work.step()?;
    work.flush()?;
    let result = (|| {
        if expected_fields.len() != columns.len() {
            return Err(failure::contract(format_args!(
                "{context} field count mismatch: expected {}, got {}",
                expected_fields.len(),
                columns.len()
            )));
        }
        let fields = expected_fields
            .iter()
            .zip(columns.iter())
            .map(|(expected_field, column)| {
                work.step()?;
                reconcile_field_to_data_type(expected_field, column.data_type(), context, work)
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Fields::from(fields))
    })();
    work.flush()?;
    result
}

fn append_value(
    state: &mut ArrayAggState,
    value: Option<Scalar>,
    work: &mut ScalarWork<'_, '_>,
) -> Result<(), KernelFailure> {
    work.flush()?;
    state.note_row_backing(std::slice::from_ref(&value), work)?;
    state.rows.append(std::iter::once(value))
}

fn build_scalar_array(
    output_type: &DataType,
    declaration: Option<&ValueTypeRef>,
    values: Vec<Option<&Scalar>>,
    work: &mut ScalarWork<'_, '_>,
) -> Result<ArrayRef, KernelFailure> {
    if declaration.is_some_and(|ty| ty.temporal().is_some()) {
        return build_tracked_scalar_array(output_type, declaration, values, work);
    }
    let child = |index| declaration.and_then(|ty| ty.child_type_at(index));
    match output_type {
        DataType::Null => {
            let mut any = false;
            for value in &values {
                work.step()?;
                any |= value.is_some();
            }
            if any {
                work.step()?;
                return Err(failure::contract("scalar output type mismatch for Null"));
            }
            Ok(Arc::new(NullArray::new(values.len())) as ArrayRef)
        }
        DataType::Boolean => {
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                work.step()?;
                match value {
                    Some(TrackedAggScalarValue::Bool(v)) => out.push(Some(*v)),
                    None => out.push(None),
                    _ => return Err(failure::contract("scalar output type mismatch for Boolean")),
                }
            }
            Ok(Arc::new(BooleanArray::from(out)) as ArrayRef)
        }
        DataType::Int8 => {
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                work.step()?;
                match value {
                    Some(TrackedAggScalarValue::Int64(v)) => {
                        let v =
                            i8::try_from(*v).map_err(|source| failure::narrow("int8", source))?;
                        out.push(Some(v));
                    }
                    None => out.push(None),
                    _ => return Err(failure::contract("scalar output type mismatch for Int8")),
                }
            }
            Ok(Arc::new(Int8Array::from(out)) as ArrayRef)
        }
        DataType::Int16 => {
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                work.step()?;
                match value {
                    Some(TrackedAggScalarValue::Int64(v)) => {
                        let v =
                            i16::try_from(*v).map_err(|source| failure::narrow("int16", source))?;
                        out.push(Some(v));
                    }
                    None => out.push(None),
                    _ => return Err(failure::contract("scalar output type mismatch for Int16")),
                }
            }
            Ok(Arc::new(Int16Array::from(out)) as ArrayRef)
        }
        DataType::Int32 => {
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                work.step()?;
                match value {
                    Some(TrackedAggScalarValue::Int64(v)) => {
                        let v =
                            i32::try_from(*v).map_err(|source| failure::narrow("int32", source))?;
                        out.push(Some(v));
                    }
                    None => out.push(None),
                    _ => return Err(failure::contract("scalar output type mismatch for Int32")),
                }
            }
            Ok(Arc::new(Int32Array::from(out)) as ArrayRef)
        }
        DataType::Int64 => {
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                work.step()?;
                match value {
                    Some(TrackedAggScalarValue::Int64(v)) => out.push(Some(*v)),
                    None => out.push(None),
                    _ => return Err(failure::contract("scalar output type mismatch for Int64")),
                }
            }
            Ok(Arc::new(Int64Array::from(out)) as ArrayRef)
        }
        DataType::Float32 => {
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                work.step()?;
                match value {
                    Some(TrackedAggScalarValue::Float64(v)) => out.push(Some(*v as f32)),
                    None => out.push(None),
                    _ => return Err(failure::contract("scalar output type mismatch for Float32")),
                }
            }
            Ok(Arc::new(Float32Array::from(out)) as ArrayRef)
        }
        DataType::Float64 => {
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                work.step()?;
                match value {
                    Some(TrackedAggScalarValue::Float64(v)) => out.push(Some(*v)),
                    None => out.push(None),
                    _ => return Err(failure::contract("scalar output type mismatch for Float64")),
                }
            }
            Ok(Arc::new(Float64Array::from(out)) as ArrayRef)
        }
        DataType::Utf8 | DataType::Utf8View | DataType::LargeBinary => {
            build_tracked_scalar_array(output_type, None, values, work)
        }
        DataType::Date32 => {
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                work.step()?;
                match value {
                    Some(TrackedAggScalarValue::Date32(v)) => out.push(Some(*v)),
                    None => out.push(None),
                    _ => return Err(failure::contract("scalar output type mismatch for Date32")),
                }
            }
            Ok(Arc::new(Date32Array::from(out)) as ArrayRef)
        }
        DataType::Timestamp(unit, tz) => {
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                work.step()?;
                match value {
                    Some(TrackedAggScalarValue::Timestamp(v)) => out.push(Some(*v)),
                    None => out.push(None),
                    _ => {
                        return Err(failure::contract(
                            "scalar output type mismatch for Timestamp",
                        ));
                    }
                }
            }
            let tz = tz.as_deref().map(|s| s.to_string());
            let array: ArrayRef = match unit {
                TimeUnit::Second => {
                    let arr = TimestampSecondArray::from(out);
                    if let Some(tz) = tz {
                        Arc::new(arr.with_timezone(tz))
                    } else {
                        Arc::new(arr)
                    }
                }
                TimeUnit::Millisecond => {
                    let arr = TimestampMillisecondArray::from(out);
                    if let Some(tz) = tz {
                        Arc::new(arr.with_timezone(tz))
                    } else {
                        Arc::new(arr)
                    }
                }
                TimeUnit::Microsecond => {
                    let arr = TimestampMicrosecondArray::from(out);
                    if let Some(tz) = tz {
                        Arc::new(arr.with_timezone(tz))
                    } else {
                        Arc::new(arr)
                    }
                }
                TimeUnit::Nanosecond => {
                    let arr = TimestampNanosecondArray::from(out);
                    if let Some(tz) = tz {
                        Arc::new(arr.with_timezone(tz))
                    } else {
                        Arc::new(arr)
                    }
                }
            };
            Ok(array)
        }
        DataType::Decimal128(precision, scale) => {
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                work.step()?;
                match value {
                    Some(TrackedAggScalarValue::Decimal128(v)) => out.push(Some(*v)),
                    None => out.push(None),
                    _ => {
                        return Err(failure::contract(
                            "scalar output type mismatch for Decimal128",
                        ));
                    }
                }
            }
            let arr = Decimal128Array::from(out)
                .with_precision_and_scale(*precision, *scale)
                .map_err(failure::constructor)?;
            Ok(Arc::new(arr) as ArrayRef)
        }
        DataType::FixedSizeBinary(width) if *width == largeint::LARGEINT_BYTE_WIDTH => {
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                work.step()?;
                match value {
                    Some(TrackedAggScalarValue::Decimal128(v)) => out.push(Some(*v)),
                    None => out.push(None),
                    _ => {
                        return Err(failure::contract(
                            "scalar output type mismatch for LargeInt",
                        ));
                    }
                }
            }
            largeint::array_from_i128_observed(&out, &mut |event| match event {
                largeint::LargeIntObservation::Step => work.step(),
                largeint::LargeIntObservation::OpaqueBoundary => work.flush(),
            })
        }
        DataType::Struct(fields) => {
            if fields.is_empty() {
                return Err(failure::contract(
                    "array_agg cannot build Struct output with no fields",
                ));
            }
            let mut null_builder = NullBufferBuilder::new(values.len());
            let mut by_field: Vec<Vec<Option<&Scalar>>> = (0..fields.len())
                .map(|_| Vec::with_capacity(values.len()))
                .collect();
            for value in values {
                work.step()?;
                match value {
                    None => {
                        null_builder.append_null();
                        for field_values in &mut by_field {
                            work.step()?;
                            field_values.push(None);
                        }
                    }
                    Some(TrackedAggScalarValue::Struct(items)) => {
                        if items.len() != fields.len() {
                            return Err(failure::contract(format_args!(
                                "scalar output type mismatch for Struct: expected {} fields, got {}",
                                fields.len(),
                                items.len()
                            )));
                        }
                        null_builder.append_non_null();
                        for (idx, item) in items.iter().enumerate() {
                            work.step()?;
                            by_field[idx].push(item.as_ref());
                        }
                    }
                    Some(other) => {
                        return Err(failure::contract(format_args!(
                            "scalar output type mismatch for Struct: got {:?}",
                            other
                        )));
                    }
                }
            }
            let mut columns = Vec::with_capacity(fields.len());
            for (idx, field) in fields.iter().enumerate() {
                work.step()?;
                columns.push(build_scalar_array(
                    field.data_type(),
                    child(idx),
                    std::mem::take(&mut by_field[idx]),
                    work,
                )?);
            }
            let output_fields =
                reconcile_fields_for_columns(fields, &columns, "array_agg struct output", work)?;
            work.flush()?;
            let out = StructArray::try_new(output_fields, columns, null_builder.finish())
                .map_err(failure::constructor)?;
            work.flush()?;
            Ok(Arc::new(out) as ArrayRef)
        }
        DataType::Map(entries_field, ordered) => {
            let DataType::Struct(entry_fields) = entries_field.data_type() else {
                return Err(failure::contract(format_args!(
                    "array_agg map entries field must be Struct, got {:?}",
                    entries_field.data_type()
                )));
            };
            if entry_fields.len() != 2 {
                return Err(failure::contract(format_args!(
                    "array_agg map entries field must contain key/value, got {} fields",
                    entry_fields.len()
                )));
            }

            let mut key_values = Vec::new();
            let mut value_values = Vec::new();
            let mut offsets = Vec::with_capacity(values.len() + 1);
            offsets.push(0_i32);
            let mut current: i32 = 0;
            let mut null_builder = NullBufferBuilder::new(values.len());

            for value in values {
                work.step()?;
                match value {
                    None => {
                        null_builder.append_null();
                        offsets.push(current);
                    }
                    Some(TrackedAggScalarValue::Map(items)) => {
                        let next = checked_map_output_offset(current, items.len())?;
                        null_builder.append_non_null();
                        for (key, value) in items {
                            work.step()?;
                            key_values.push(key.as_ref());
                            value_values.push(value.as_ref());
                        }
                        current = next;
                        offsets.push(current);
                    }
                    Some(other) => {
                        return Err(failure::contract(format_args!(
                            "scalar output type mismatch for Map: got {:?}",
                            other
                        )));
                    }
                }
            }

            let key_array =
                build_scalar_array(entry_fields[0].data_type(), child(0), key_values, work)?;
            let value_array =
                build_scalar_array(entry_fields[1].data_type(), child(1), value_values, work)?;
            let entries_fields = if key_array.null_count() > 0 && !entry_fields[0].is_nullable() {
                let mut adjusted = entry_fields.iter().cloned().collect::<Vec<_>>();
                adjusted[0] = Arc::new(Field::new(
                    entry_fields[0].name(),
                    entry_fields[0].data_type().clone(),
                    true,
                ));
                Fields::from(adjusted)
            } else {
                entry_fields.clone()
            };
            let entries =
                StructArray::try_new(entries_fields.clone(), vec![key_array, value_array], None)
                    .map_err(failure::constructor)?;
            let entries_field = Arc::new(Field::new(
                entries_field.name(),
                DataType::Struct(entries_fields),
                entries_field.is_nullable(),
            ));
            let out = MapArray::try_new(
                entries_field,
                OffsetBuffer::new(offsets.into()),
                entries,
                null_builder.finish(),
                *ordered,
            )
            .map_err(failure::constructor)?;
            Ok(Arc::new(out) as ArrayRef)
        }
        DataType::List(field) => {
            let mut flattened = Vec::new();
            let mut offsets = Vec::with_capacity(values.len() + 1);
            offsets.push(0_i32);
            let mut current: i32 = 0;
            let mut null_builder = NullBufferBuilder::new(values.len());
            for value in values {
                work.step()?;
                match value {
                    None => {
                        null_builder.append_null();
                        offsets.push(current);
                    }
                    Some(TrackedAggScalarValue::List(items)) => {
                        current = checked_list_output_offset(current, items.len())?;
                        flattened.extend(items.iter().map(Option::as_ref));
                        null_builder.append_non_null();
                        offsets.push(current);
                    }
                    Some(other) => {
                        return Err(failure::contract(format_args!(
                            "scalar output type mismatch for List: got {:?}",
                            other
                        )));
                    }
                }
            }
            let child_values = build_scalar_array(field.data_type(), child(0), flattened, work)?;
            let list_field = reconcile_field_to_data_type(
                field,
                child_values.data_type(),
                "array_agg list item",
                work,
            )?;
            let out = ListArray::try_new(
                list_field,
                OffsetBuffer::new(offsets.into()),
                child_values,
                null_builder.finish(),
            )
            .map_err(failure::constructor)?;
            Ok(Arc::new(out) as ArrayRef)
        }
        other => Err(failure::contract(format_args!(
            "unsupported scalar output type: {:?}",
            other
        ))),
    }
}

/// Frozen intermediate-carrier rejection. The error retains shape facts only.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ArrayAggMergeInputError {
    EmptyStruct { fields: usize },
    FirstFieldNotList,
    NotListOrStruct,
}
impl std::fmt::Display for ArrayAggMergeInputError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EmptyStruct { fields } => write!(
                f,
                "array_agg merge struct input expects at least 1 field, got {fields}"
            ),
            Self::FirstFieldNotList => {
                f.write_str("array_agg merge struct field[0] must be ListArray")
            }
            Self::NotListOrStruct => {
                f.write_str("array_agg merge input must be ListArray or StructArray")
            }
        }
    }
}
impl std::error::Error for ArrayAggMergeInputError {}
impl novarocks_failure_types::FailureProjection for ArrayAggMergeInputError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact, FailureReason, domain};
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::KERNEL, std::num::NonZeroU16::new(154).unwrap()),
        )
    }
}
impl novarocks_failure_types::OuterFailureProjection for ArrayAggMergeInputError {}
impl From<ArrayAggMergeInputError> for KernelFailure {
    fn from(source: ArrayAggMergeInputError) -> Self {
        novarocks_functions::KernelFailure::from_domain(source)
    }
}
pub(super) fn merge_input_list_array(
    array: &ArrayRef,
) -> Result<(&ListArray, Option<&StructArray>), ArrayAggMergeInputError> {
    if let Some(list) = array.as_any().downcast_ref::<ListArray>() {
        return Ok((list, None));
    }
    if let Some(struct_arr) = array.as_any().downcast_ref::<StructArray>() {
        if struct_arr.num_columns() < 1 {
            return Err(ArrayAggMergeInputError::EmptyStruct {
                fields: struct_arr.num_columns(),
            });
        }
        let list = struct_arr
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or(ArrayAggMergeInputError::FirstFieldNotList)?;
        return Ok((list, Some(struct_arr)));
    }
    Err(ArrayAggMergeInputError::NotListOrStruct)
}
/// Exact arena-free row computation. Each address came from an evaluated
/// carrier, and the first column is the one `distinct` was bound to.
pub(super) fn update_row<'a>(
    state: &mut ArrayAggState,
    config: &ArrayAggConfig<'_>,
    distinct: Option<&BoundValues<'_>>,
    mut columns: impl ExactSizeIterator<Item = (&'a ArrayRef, usize)>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    work.step()?;
    let (array, row) = columns
        .next()
        .ok_or_else(|| failure::contract("array_agg input missing"))?;
    let occurrence = match distinct {
        Some(input) => match state.admit(input, row, work)? {
            Some(first) => Some(first),
            None => return Ok(()),
        },
        None => None,
    };
    let mut scalar_work = ScalarWork::new(Some(work));
    let work = &mut scalar_work;
    let payload = tracked_scalar_from_typed_array(
        array,
        row,
        Some(config.declaration),
        &state.allocator,
        work,
    )?;
    if config.ordering.is_empty() {
        append_value(state, payload, work)?;
    } else {
        let mut row_values = aggregate_vec_with_capacity(
            &state.allocator,
            1 + columns.len(),
            "reserve array_agg input row",
            work,
        )?;
        row_values.push(payload);
        for (key, (column, row)) in config.ordering.iter().zip(columns) {
            work.step()?;
            row_values.push(key.read(column, row, &state.allocator, work)?);
        }
        state.push_row(row_values, work)?;
    }
    if let Some(first) = occurrence {
        state.record(first);
    }
    Ok(())
}
/// `distinct` is bound to the elements of the carrier's first list.
pub(super) fn merge_row(
    state: &mut ArrayAggState,
    config: &ArrayAggConfig<'_>,
    distinct: Option<&BoundValues<'_>>,
    array: &ArrayRef,
    row: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    let (first_list, struct_arr) = merge_input_list_array(array)?;
    let first_values = first_list.values();
    let first_offsets = first_list.value_offsets();
    work.step()?;
    if struct_arr.map(|s| s.is_null(row)).unwrap_or(false) || first_list.is_null(row) {
        return Ok(());
    }
    let start = first_offsets[row] as usize;
    let end = first_offsets[row + 1] as usize;
    for idx in start..end {
        work.step()?;
        let occurrence = match distinct {
            Some(input) => match state.admit(input, idx, work)? {
                Some(first) => Some(first),
                None => continue,
            },
            None => None,
        };
        let work = &mut ScalarWork::new(Some(&mut *work));
        if let Some(struct_arr) = struct_arr {
            let mut row_values = aggregate_vec_with_capacity(
                &state.allocator,
                struct_arr.num_columns(),
                "reserve array_agg merge row",
                work,
            )?;
            for (col_idx, col) in struct_arr.columns().iter().enumerate() {
                work.step()?;
                let list = col.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                    failure::contract(format_args!(
                        "array_agg merge struct field[{}] must be ListArray",
                        col_idx
                    ))
                })?;
                if list.is_null(row) {
                    row_values.push(None);
                    continue;
                }
                let offsets = list.value_offsets();
                if offsets[row] != first_offsets[row] || offsets[row + 1] != first_offsets[row + 1]
                {
                    return Err(failure::contract(format_args!(
                        "array_agg merge struct field[{}] offsets mismatch",
                        col_idx
                    )));
                }
                row_values.push(if col_idx == 0 {
                    tracked_scalar_from_typed_array(
                        list.values(),
                        idx,
                        Some(config.declaration),
                        &state.allocator,
                        work,
                    )?
                } else {
                    config.ordering[col_idx - 1].read(list.values(), idx, &state.allocator, work)?
                });
            }
            state.push_row(row_values, work)?;
        } else {
            let value = tracked_scalar_from_typed_array(
                first_values,
                idx,
                Some(config.declaration),
                &state.allocator,
                work,
            )?;
            append_value(state, value, work)?;
        }
        if let Some(first) = occurrence {
            state.record(first);
        }
    }
    Ok(())
}

pub(super) fn build_array<'s>(
    spec: &ArrayAggConfig<'_>,
    states: impl ExactSizeIterator<Item = &'s ArrayAggState>,
    output_intermediate: bool,
    work: &mut ScalarWork<'_, '_>,
) -> Result<ArrayRef, KernelFailure> {
    let target_type = if output_intermediate {
        spec.intermediate_type
            .ok_or_else(|| failure::contract("array_agg has no merge state"))?
    } else {
        spec.output_type
    };
    match target_type {
        DataType::List(list_field) => {
            let mut flattened = Vec::new();
            let mut validity = NullBufferBuilder::new(states.len());
            let mut out_offsets = Vec::with_capacity(states.len() + 1);
            out_offsets.push(0_i32);
            let mut current: i32 = 0;
            for state in states {
                work.step()?;
                let start = flattened.len();
                if output_intermediate {
                    for row in state.rows.iter() {
                        work.step()?;
                        flattened.push(row[0].as_ref());
                    }
                } else {
                    for row in ordered_rows(spec.ordering, state, work)? {
                        work.step()?;
                        flattened.push(row[0].as_ref());
                    }
                }
                current = checked_list_output_offset(current, flattened.len() - start)?;
                out_offsets.push(current);
                validity.append(output_intermediate || flattened.len() != start);
            }
            let values = build_scalar_array(
                list_field.data_type(),
                Some(spec.declaration),
                flattened,
                work,
            )?;
            let output_list_field = reconcile_field_to_data_type(
                list_field,
                values.data_type(),
                "array_agg output list item",
                work,
            )?;
            let list_out = ListArray::try_new(
                output_list_field,
                OffsetBuffer::new(out_offsets.into()),
                values,
                validity.finish(),
            )
            .map_err(failure::constructor)?;
            Ok(Arc::new(list_out) as ArrayRef)
        }
        DataType::Struct(fields) => {
            let first = fields.first().ok_or_else(|| {
                failure::contract("array_agg struct target type must contain at least 1 field")
            })?;
            let DataType::List(_) = first.data_type() else {
                return Err(failure::contract(format_args!(
                    "array_agg struct field[0] must be List, got {:?}",
                    first.data_type()
                )));
            };
            let mut flattened_by_col: Vec<Vec<Option<&Scalar>>> =
                (0..fields.len()).map(|_| Vec::new()).collect();
            let mut out_offsets = Vec::with_capacity(states.len() + 1);
            out_offsets.push(0_i32);
            let mut current: i32 = 0;

            for state in states {
                work.step()?;
                let mut append =
                    |row: Row<'s>, work: &mut ScalarWork<'_, '_>| -> Result<(), KernelFailure> {
                        work.step()?;
                        for (idx, values) in flattened_by_col.iter_mut().enumerate() {
                            work.step()?;
                            values.push(if output_intermediate || idx == 0 {
                                row.get(idx).and_then(Option::as_ref)
                            } else {
                                None
                            });
                        }
                        Ok(())
                    };
                if output_intermediate {
                    current = checked_list_output_offset(current, state.rows.len())?;
                    for row in state.rows.iter() {
                        append(row, work)?;
                    }
                } else {
                    let rows = ordered_rows(spec.ordering, state, work)?;
                    current = checked_list_output_offset(current, rows.len())?;
                    for row in rows {
                        append(row, work)?;
                    }
                }
                out_offsets.push(current);
            }
            let mut columns = Vec::with_capacity(fields.len());
            for (idx, (field, values)) in fields.iter().zip(flattened_by_col).enumerate() {
                work.step()?;
                let DataType::List(list_field) = field.data_type() else {
                    return Err(failure::contract(format_args!(
                        "array_agg struct field[{}] must be List, got {:?}",
                        idx,
                        field.data_type()
                    )));
                };
                let declaration = (idx == 0).then_some(spec.declaration);
                let values = build_scalar_array(list_field.data_type(), declaration, values, work)?;
                let output_list_field = reconcile_field_to_data_type(
                    list_field,
                    values.data_type(),
                    "array_agg intermediate list item",
                    work,
                )?;
                let list = ListArray::try_new(
                    output_list_field,
                    OffsetBuffer::new(out_offsets.clone().into()),
                    values,
                    None,
                )
                .map_err(failure::constructor)?;
                columns.push(Arc::new(list) as ArrayRef);
            }

            let output_fields = reconcile_fields_for_columns(
                fields,
                &columns,
                "array_agg intermediate struct output",
                work,
            )?;
            Ok(Arc::new(
                StructArray::try_new(output_fields, columns, None).map_err(failure::constructor)?,
            ) as ArrayRef)
        }
        other => Err(failure::contract(format_args!(
            "array_agg target type must be List or Struct(List...), got {:?}",
            other
        ))),
    }
}

#[cfg(test)]
mod merge_input_failure_tests {
    use super::*;
    use novarocks_failure_types::{FailureClass, FailureProjection};
    #[test]
    fn merge_carrier_refusal_retains_its_author_and_drops_schema_owners() {
        let field = Arc::new(Field::new(
            "ResourceExhausted numeric overflow",
            DataType::Int32,
            true,
        ));
        let weak = Arc::downgrade(&field);
        let input: ArrayRef = Arc::new(
            StructArray::try_new(
                vec![field.clone()].into(),
                vec![Arc::new(Int32Array::from(vec![1]))],
                None,
            )
            .unwrap(),
        );
        let source = merge_input_list_array(&input).unwrap_err();
        assert_eq!(source, ArrayAggMergeInputError::FirstFieldNotList);
        let original = source.failure_fact();
        let failure = KernelFailure::from(source);
        assert_eq!(failure.failure_fact(), original);
        assert_eq!(original.class(), FailureClass::Invariant);
        assert!(
            matches!(failure, novarocks_functions::KernelFailure::Source(ref cause) if std::error::Error::source(cause).unwrap().downcast_ref::<ArrayAggMergeInputError>().is_some())
        );
        drop(input);
        drop(field);
        assert!(weak.upgrade().is_none());
    }
}

#[cfg(test)]
mod tests;
