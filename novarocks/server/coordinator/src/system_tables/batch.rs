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

//! Arrow construction inside the original statement CPU creator. Every payload
//! and retained Arrow node is funded before allocation, including List children.
use super::construction::{array_layout, control_error, layout_error, validate_value};
use super::source::{SystemTableRow, SystemValue};
use arrow::array::{
    ArrayRef, BooleanArray, FixedSizeBinaryArray, Float64Array, Int64Array, ListArray, MapArray,
    StringArray, StringViewArray, StructArray, TimestampMillisecondArray, TimestampNanosecondArray,
};
use arrow::buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, Field, FieldRef, Schema, TimeUnit};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_functions::selected_copy::{
    CopyConstructionError, preflight_arrow_node_structure_construction,
};
use novarocks_query::system_tables::SystemTableError;
use novarocks_scalar_types::owned_resources::layout::arc_layout;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl, ValueSchemaCreation,
};
use novarocks_sql::system_table::SystemTableDeclaration;
use novarocks_value_arrays::{
    ByteLayout, ValueError, ValueFailure,
    build::{ValueBuilder, WriteFailure},
    control::ValueStructure,
};
use std::{alloc::Layout, cell::RefCell, sync::Arc};
fn exhausted() -> SystemTableError {
    control_error(CompileControlError::ResourceExhausted)
}
fn request(
    creation: &mut ValueSchemaCreation<'_, CompileControlError>,
    layout: Layout,
) -> Result<(), SystemTableError> {
    if layout.size() != 0 {
        creation.request_layout(layout).map_err(control_error)?;
    }
    Ok(())
}
fn request_arc<T>(
    creation: &mut ValueSchemaCreation<'_, CompileControlError>,
) -> Result<(), SystemTableError> {
    creation
        .request_layout(arc_layout(Layout::new::<T>()).map_err(layout_error)?)
        .map_err(control_error)
}
fn exact_vec<T>(count: usize) -> Result<Vec<T>, SystemTableError> {
    let mut result = Vec::new();
    result.try_reserve_exact(count).map_err(|_| exhausted())?;
    Ok(result)
}
fn bitmap(rows: &[SystemTableRow], column: usize) -> Result<NullBuffer, SystemTableError> {
    let count = rows.len().checked_add(7).ok_or_else(exhausted)? / 8;
    let mut bits = exact_vec::<u8>(count)?;
    bits.resize(count, 0);
    for (row, values) in rows.iter().enumerate() {
        if !values[column].is_null() {
            bits[row / 8] |= 1 << (row % 8);
        }
    }
    Ok(NullBuffer::new(BooleanBuffer::new(
        Buffer::from_vec(bits),
        0,
        rows.len(),
    )))
}
fn node(
    ty: &DataType,
    nulls: bool,
    creation: &mut ValueSchemaCreation<'_, CompileControlError>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), SystemTableError> {
    preflight_arrow_node_structure_construction(ty, nulls, creation, &mut |_| work.step()).map_err(
        |error| match error {
            CopyConstructionError::Creator(error) => control_error(error),
            CopyConstructionError::Resource(error) => layout_error(error),
            CopyConstructionError::Copy(error) => {
                SystemTableError::Internal(format!("system table structure model refused: {error}"))
            }
        },
    )
}
fn strings<'a>(
    values: impl Iterator<Item = Option<&'a str>>,
    count: usize,
    bytes: usize,
    nulls: Option<NullBuffer>,
    creation: &mut ValueSchemaCreation<'_, CompileControlError>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<StringArray, SystemTableError> {
    i32::try_from(bytes).map_err(|_| {
        SystemTableError::InvalidRequest(
            "system table batch exceeds Arrow UTF8 offset width".into(),
        )
    })?;
    request(creation, array_layout::<u8>(bytes)?)?;
    request(
        creation,
        array_layout::<i32>(count.checked_add(1).ok_or_else(exhausted)?)?,
    )?;
    let mut payload = exact_vec::<u8>(bytes)?;
    let mut offsets = exact_vec::<i32>(count + 1)?;
    offsets.push(0);
    for value in values {
        work.step().map_err(control_error)?;
        if let Some(value) = value {
            payload.extend_from_slice(value.as_bytes());
        }
        offsets.push(i32::try_from(payload.len()).expect("preflight UTF8 extent"));
    }
    StringArray::try_new(
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        Buffer::from_vec(payload),
        nulls,
    )
    .map_err(|error| SystemTableError::Internal(format!("build system-table UTF8: {error}")))
}
/// Fund the nested field that the declared type materializes again.
fn nested_field(
    field: &Field,
    creation: &mut ValueSchemaCreation<'_, CompileControlError>,
) -> Result<(), SystemTableError> {
    request_arc::<Field>(creation)?;
    request(creation, array_layout::<u8>(field.name().len())?)
}
fn offsets(
    lengths: impl ExactSizeIterator<Item = usize>,
    creation: &mut ValueSchemaCreation<'_, CompileControlError>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<OffsetBuffer<i32>, SystemTableError> {
    let count = lengths.len().checked_add(1).ok_or_else(exhausted)?;
    request(creation, array_layout::<i32>(count)?)?;
    let mut offsets = exact_vec::<i32>(count)?;
    offsets.push(0);
    let mut end = 0usize;
    for length in lengths {
        work.step().map_err(control_error)?;
        end = end.checked_add(length).ok_or_else(exhausted)?;
        offsets.push(i32::try_from(end).map_err(|_| {
            SystemTableError::InvalidRequest("system table batch exceeds Arrow offset width".into())
        })?);
    }
    Ok(OffsetBuffer::new(ScalarBuffer::from(offsets)))
}
fn doubles(
    values: impl Iterator<Item = f64>,
    count: usize,
    nulls: Option<NullBuffer>,
    creation: &mut ValueSchemaCreation<'_, CompileControlError>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Float64Array, SystemTableError> {
    request(creation, array_layout::<f64>(count)?)?;
    let mut payload = exact_vec::<f64>(count)?;
    for value in values {
        work.step().map_err(control_error)?;
        payload.push(value);
    }
    Ok(Float64Array::new(ScalarBuffer::from(payload), nulls))
}
fn view_strings<'a>(
    values: impl Iterator<Item = Option<&'a str>>,
    creation: &mut ValueSchemaCreation<'_, CompileControlError>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<ArrayRef, SystemTableError> {
    fn failure(error: ValueFailure<SystemTableError>) -> SystemTableError {
        match error {
            ValueFailure::Caller(error) => error,
            ValueFailure::Value(error) => {
                let kind = match error {
                    ValueError::Allocation { .. } => ConnectorErrorKind::ResourceExhausted,
                    ValueError::Representation(_) => ConnectorErrorKind::InvalidRequest,
                    _ => ConnectorErrorKind::Internal,
                };
                ConnectorError::from_domain(kind, error).into()
            }
        }
    }
    let creation = RefCell::new(creation);
    let mut growth = |layout| request(&mut creation.borrow_mut(), layout);
    let mut step = |units: usize| {
        if units == 0 {
            return work.flush().map_err(control_error);
        }
        for _ in 0..units {
            work.step().map_err(control_error)?;
        }
        Ok(())
    };
    let mut builder = ValueBuilder::new(ByteLayout::Utf8View);
    for value in values {
        let append = match value {
            Some(value) => builder.append_str(value, &mut growth, &mut step),
            None => builder.append_null(&mut growth, &mut step),
        };
        match append {
            Ok(()) => (),
            Err(WriteFailure::Failure(error)) => return Err(failure(error)),
            Err(WriteFailure::Full) => {
                return Err(SystemTableError::Internal(
                    "system table view batch exceeded its staged Arrow representation".into(),
                ));
            }
        }
    }
    builder
        .finish_structured_observed(&mut growth, &mut step, &mut |event| {
            let mut creation = creation.borrow_mut();
            match event {
                ValueStructure::SharedOwner(layout) => request(&mut creation, layout),
                ValueStructure::ByteArray { .. } => request_arc::<StringViewArray>(&mut creation),
            }
        })
        .map(|result| result.array)
        .map_err(failure)
}

pub(crate) fn build_system_table_batch(
    declaration: &SystemTableDeclaration,
    required_columns: &[usize],
    rows: &[SystemTableRow],
    creation: &mut ValueSchemaCreation<'_, CompileControlError>,
    control: &dyn PureCompileControl,
) -> Result<RecordBatch, SystemTableError> {
    if rows.is_empty() || rows.iter().any(|row| row.len() != required_columns.len()) {
        return Err(SystemTableError::Internal(
            "system-table batch has empty rows or inconsistent width".into(),
        ));
    }
    let mut work =
        CompileCheckpoints::try_new(control, CompilePhase::LowerProgram).map_err(control_error)?;
    request(creation, array_layout::<FieldRef>(required_columns.len())?)?;
    creation
        .request_layout(
            arc_layout(array_layout::<FieldRef>(required_columns.len())?).map_err(layout_error)?,
        )
        .map_err(control_error)?;
    request(creation, array_layout::<ArrayRef>(required_columns.len())?)?;
    request_arc::<Schema>(creation)?;
    let mut fields = exact_vec::<FieldRef>(required_columns.len())?;
    let mut arrays = exact_vec::<ArrayRef>(required_columns.len())?;
    for (column, &ordinal) in required_columns.iter().enumerate() {
        work.step().map_err(control_error)?;
        let declared = declaration.columns.get(ordinal).ok_or_else(|| {
            SystemTableError::InvalidRequest("invalid system-table projection ordinal".into())
        })?;
        let ty = declared.value_type.data_type();
        let mut bytes = 0usize;
        let mut items = 0usize;
        let mut has_nulls = false;
        for row in rows {
            work.step().map_err(control_error)?;
            validate_value(row[column].as_ref(), ty, declared.value_type.nullable())?;
            match &row[column] {
                SystemValue::Null => has_nulls = true,
                SystemValue::Utf8(value) => {
                    bytes = bytes.checked_add(value.len()).ok_or_else(exhausted)?
                }
                SystemValue::Utf8List(values) => {
                    items = items.checked_add(values.len()).ok_or_else(exhausted)?;
                    for value in values {
                        work.step().map_err(control_error)?;
                        bytes = bytes.checked_add(value.len()).ok_or_else(exhausted)?;
                    }
                }
                SystemValue::Float64Map(entries) => {
                    items = items.checked_add(entries.len()).ok_or_else(exhausted)?
                }
                _ => {}
            }
        }
        if *ty != DataType::Utf8View {
            node(ty, has_nulls, creation, &mut work)?;
        }
        request_arc::<Field>(creation)?;
        request(creation, array_layout::<u8>(declared.name.len())?)?;
        // FVT materialization constructs a new nested Field; fund that actual
        // child before calling the same author used for every declared type.
        match ty {
            DataType::List(child) => nested_field(child, creation)?,
            DataType::Map(entries, _) => {
                nested_field(entries, creation)?;
                if let DataType::Struct(fields) = entries.data_type() {
                    request(
                        creation,
                        arc_layout(array_layout::<FieldRef>(fields.len())?)
                            .map_err(layout_error)?,
                    )?;
                    for field in fields {
                        nested_field(field, creation)?;
                    }
                }
            }
            _ => {}
        }
        let field = Arc::new(
            declared
                .value_type
                .try_to_field(declared.name.clone())
                .map_err(|error| SystemTableError::Internal(error.to_string()))?,
        );
        let nulls = if has_nulls && *ty != DataType::Utf8View {
            request(
                creation,
                array_layout::<u8>(rows.len().checked_add(7).ok_or_else(exhausted)? / 8)?,
            )?;
            Some(bitmap(rows, column)?)
        } else {
            None
        };
        let array: ArrayRef = match ty {
            DataType::Utf8View => view_strings(
                rows.iter().map(|r| match &r[column] {
                    SystemValue::Utf8(value) => Some(value.as_str()),
                    _ => None,
                }),
                creation,
                &mut work,
            )?,
            DataType::Utf8 => Arc::new(strings(
                rows.iter().map(|r| match &r[column] {
                    SystemValue::Utf8(v) => Some(v.as_str()),
                    _ => None,
                }),
                rows.len(),
                bytes,
                nulls,
                creation,
                &mut work,
            )?),
            DataType::Int64
            | DataType::Timestamp(TimeUnit::Millisecond | TimeUnit::Nanosecond, _) => {
                request(creation, array_layout::<i64>(rows.len())?)?;
                let mut values = exact_vec::<i64>(rows.len())?;
                for row in rows {
                    work.step().map_err(control_error)?;
                    values.push(match row[column] {
                        SystemValue::Int64(v)
                        | SystemValue::TimestampMillis(v)
                        | SystemValue::TimestampNanos(v) => v,
                        _ => 0,
                    });
                }
                match ty {
                    DataType::Int64 => Arc::new(Int64Array::new(ScalarBuffer::from(values), nulls)),
                    DataType::Timestamp(TimeUnit::Millisecond, zone) => Arc::new(
                        TimestampMillisecondArray::new(ScalarBuffer::from(values), nulls)
                            .with_timezone_opt(zone.clone()),
                    ),
                    DataType::Timestamp(TimeUnit::Nanosecond, zone) => Arc::new(
                        TimestampNanosecondArray::new(ScalarBuffer::from(values), nulls)
                            .with_timezone_opt(zone.clone()),
                    ),
                    _ => unreachable!(),
                }
            }
            DataType::FixedSizeBinary(14)
                if declared.value_type.value_type().temporal()
                    == Some(novarocks_query::system_tables::QUERY_OBSERVATION_TIME) =>
            {
                let payload_len = rows.len().checked_mul(14).ok_or_else(exhausted)?;
                request(creation, array_layout::<u8>(payload_len)?)?;
                let mut payload = exact_vec::<u8>(payload_len)?;
                for row in rows {
                    work.step().map_err(control_error)?;
                    let bytes = match row[column] {
                        SystemValue::ZonedTimestamp(value) => value,
                        SystemValue::Null => [0; 14],
                        _ => unreachable!("validated zoned timestamp"),
                    };
                    payload.extend_from_slice(&bytes);
                }
                Arc::new(
                    FixedSizeBinaryArray::try_new(14, Buffer::from_vec(payload), nulls).map_err(
                        |error| {
                            SystemTableError::Internal(format!(
                                "build system-table zoned timestamp: {error}"
                            ))
                        },
                    )?,
                )
            }
            DataType::Boolean => {
                let count = rows.len().checked_add(7).ok_or_else(exhausted)? / 8;
                request(creation, array_layout::<u8>(count)?)?;
                let mut values = exact_vec::<u8>(count)?;
                values.resize(count, 0);
                for (i, row) in rows.iter().enumerate() {
                    work.step().map_err(control_error)?;
                    if matches!(row[column], SystemValue::Boolean(true)) {
                        values[i / 8] |= 1 << (i % 8);
                    }
                }
                Arc::new(BooleanArray::new(
                    BooleanBuffer::new(Buffer::from_vec(values), 0, rows.len()),
                    nulls,
                ))
            }
            DataType::List(item) => {
                let offsets = offsets(
                    rows.iter().map(|row| match &row[column] {
                        SystemValue::Utf8List(values) => values.len(),
                        _ => 0,
                    }),
                    creation,
                    &mut work,
                )?;
                let text = rows
                    .iter()
                    .flat_map(|row| match &row[column] {
                        SystemValue::Utf8List(values) => values.as_slice(),
                        _ => &[],
                    })
                    .map(|s| Some(s.as_str()));
                let values = if *item.data_type() == DataType::Utf8View {
                    view_strings(text, creation, &mut work)?
                } else {
                    node(&DataType::Utf8, false, creation, &mut work)?;
                    Arc::new(strings(text, items, bytes, None, creation, &mut work)?)
                };
                let DataType::List(child) = field.data_type() else {
                    unreachable!()
                };
                Arc::new(
                    ListArray::try_new(child.clone(), offsets, values, nulls).map_err(|error| {
                        SystemTableError::Internal(format!("build system-table List: {error}"))
                    })?,
                )
            }
            DataType::Float64 => Arc::new(doubles(
                rows.iter().map(|row| match row[column] {
                    SystemValue::Float64(value) => value,
                    _ => 0.0,
                }),
                rows.len(),
                nulls,
                creation,
                &mut work,
            )?),
            DataType::Map(_, _) => {
                let offsets = offsets(
                    rows.iter().map(|row| match &row[column] {
                        SystemValue::Float64Map(entries) => entries.len(),
                        _ => 0,
                    }),
                    creation,
                    &mut work,
                )?;
                let DataType::Map(entries, ordered) = field.data_type() else {
                    unreachable!()
                };
                let DataType::Struct(children) = entries.data_type() else {
                    return Err(SystemTableError::Internal(
                        "system-table Map entries are not a Struct".into(),
                    ));
                };
                let pairs = || {
                    rows.iter().flat_map(|row| match &row[column] {
                        SystemValue::Float64Map(entries) => entries.as_slice(),
                        _ => &[],
                    })
                };
                node(entries.data_type(), false, creation, &mut work)?;
                node(&DataType::Float64, false, creation, &mut work)?;
                let keys = doubles(
                    pairs().map(|entry| entry.0),
                    items,
                    None,
                    creation,
                    &mut work,
                )?;
                node(&DataType::Float64, false, creation, &mut work)?;
                let values = doubles(
                    pairs().map(|entry| entry.1),
                    items,
                    None,
                    creation,
                    &mut work,
                )?;
                let failure = |error: arrow::error::ArrowError| {
                    SystemTableError::Internal(format!("build system-table Map: {error}"))
                };
                let columns: Vec<ArrayRef> = vec![Arc::new(keys), Arc::new(values)];
                let pairs =
                    StructArray::try_new(children.clone(), columns, None).map_err(failure)?;
                Arc::new(
                    MapArray::try_new(entries.clone(), offsets, pairs, nulls, *ordered)
                        .map_err(failure)?,
                )
            }
            _ => {
                return Err(SystemTableError::Internal(
                    "unsupported system-table column construction".into(),
                ));
            }
        };
        fields.push(field);
        arrays.push(array);
    }
    let batch = RecordBatch::try_new_with_options(
        Arc::new(Schema::new(fields)),
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(rows.len())),
    )
    .map_err(|error| SystemTableError::Internal(format!("build system-table batch: {error}")))?;
    work.finish().map_err(control_error)?;
    Ok(batch)
}
