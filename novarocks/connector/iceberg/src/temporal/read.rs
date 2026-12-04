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

use std::{alloc::Layout, collections::HashSet, ops::Range, sync::Arc};

use arrow::array::{
    Array, ArrayRef, FixedSizeBinaryArray, Float32Array, Float64Array, Int64Array, ListArray,
    MapArray, StructArray, Time64MicrosecondArray, TimestampMicrosecondArray,
    TimestampNanosecondArray, make_array,
};
use arrow::buffer::{Buffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, FieldRef, Fields, TimeUnit};
use arrow::row::{RowConverter, SortField};
use novarocks_spi::connector::{ConnectorError, ConnectorErrorKind};
use novarocks_type_contract::{TemporalCarrier, TemporalType};
use novarocks_value_arrays::{
    ValueFailure, control::Allocation, decode::PreparedTemporalArray, reachability::SelectionSet,
    visit_reachable_child_rows_observed,
};

use crate::iceberg::spec::Type;

struct TemporalConversion<'a, 'allocation> {
    check_active: &'a mut dyn FnMut() -> Result<(), ConnectorError>,
    allocation: &'a mut Allocation<'allocation, ConnectorError>,
    writing: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum TemporalReadProjection {
    Identity,
    Leaf(TemporalType),
    Struct(Box<[Self]>),
    List(Box<Self>),
    Map {
        entries: Box<Self>,
        check_keys: bool,
    },
}

impl TemporalReadProjection {
    pub(crate) fn from_type(ty: &Type) -> Self {
        match ty {
            Type::Primitive(primitive) => match super::declaration(primitive) {
                Some(TemporalType::Timestamp(precision)) if precision.fits_microseconds() => {
                    Self::Identity
                }
                Some(declaration) => Self::Leaf(declaration),
                None => Self::Identity,
            },
            Type::Struct(fields) => Self::fields(
                fields
                    .fields()
                    .iter()
                    .map(|field| Self::from_type(&field.field_type)),
            ),
            Type::List(list) => {
                let element = Self::from_type(&list.element_field.field_type);
                if element.is_identity() {
                    Self::Identity
                } else {
                    Self::List(Box::new(element))
                }
            }
            Type::Map(map) => {
                let entries = Self::fields(
                    [&map.key_field, &map.value_field]
                        .into_iter()
                        .map(|field| Self::from_type(&field.field_type)),
                );
                let check_keys = contains_temporal(&map.key_field.field_type);
                if entries.is_identity() && !check_keys {
                    Self::Identity
                } else {
                    Self::Map {
                        entries: Box::new(entries),
                        check_keys,
                    }
                }
            }
            Type::Variant(_) => Self::Identity,
        }
    }

    fn fields(children: impl Iterator<Item = Self>) -> Self {
        let children: Box<[Self]> = children.collect();
        if children.iter().all(Self::is_identity) {
            Self::Identity
        } else {
            Self::Struct(children)
        }
    }

    pub(crate) fn is_identity(&self) -> bool {
        matches!(self, Self::Identity)
    }

    pub(crate) fn needs_read_conversion(&self) -> bool {
        match self {
            Self::Identity => false,
            Self::Leaf(_) => true,
            Self::Struct(children) => children.iter().any(Self::needs_read_conversion),
            Self::List(child) | Self::Map { entries: child, .. } => child.needs_read_conversion(),
        }
    }

    /// Bound the canonical buffers built for this physical span. A rebased
    /// LIST/MAP may allocate a new offset buffer; an unchanged leaf aliases.
    pub(crate) fn additional_read_bytes(
        &self,
        input: &ArrayRef,
        rows: Range<usize>,
        path: &str,
        check_active: &mut impl FnMut() -> Result<(), ConnectorError>,
    ) -> Result<u128, ConnectorError> {
        check_active()?;
        if rows.end > input.len() {
            return Err(layout_error(path));
        }
        match self {
            Self::Identity => Ok(0),
            Self::Leaf(declaration) => {
                let width = match declaration.carrier() {
                    DataType::Int64 => 8,
                    DataType::FixedSizeBinary(width) => width as u128,
                    _ => return Err(layout_error(path)),
                };
                Ok((rows.len() as u128) * width + (rows.len() as u128).div_ceil(8))
            }
            Self::Struct(children) => {
                let array = input
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| layout_error(path))?;
                struct_read_bytes(children, array, rows, path, check_active)
            }
            Self::List(child) => {
                let array = input
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| layout_error(path))?;
                let values = child_span(array.offsets(), &rows, path)?;
                Ok(((rows.len() as u128) + 1) * 4
                    + child.additional_read_bytes(array.values(), values, path, check_active)?)
            }
            Self::Map { entries, .. } => {
                let Self::Struct(children) = entries.as_ref() else {
                    return Ok(0);
                };
                let array = input
                    .as_any()
                    .downcast_ref::<MapArray>()
                    .ok_or_else(|| layout_error(path))?;
                let values = child_span(array.offsets(), &rows, path)?;
                Ok(((rows.len() as u128) + 1) * 4
                    + struct_read_bytes(children, array.entries(), values, path, check_active)?)
            }
        }
    }

    pub(crate) fn child(&self, ordinal: usize) -> &Self {
        match self {
            Self::Struct(children) => children.get(ordinal).unwrap_or(&Self::Identity),
            Self::List(child) | Self::Map { entries: child, .. } if ordinal == 0 => child,
            _ => &Self::Identity,
        }
    }

    pub(crate) fn write_layout(&self, input: &DataType) -> Result<DataType, &'static str> {
        let field = |field: &FieldRef, child: &Self| {
            let data_type = child.write_layout(field.data_type())?;
            Ok(Arc::new(field.as_ref().clone().with_data_type(data_type)))
        };
        Ok(match (self, input) {
            (Self::Identity, _) => input.clone(),
            (Self::Leaf(declaration), _) if input == &declaration.carrier() => {
                storage_layout(*declaration)
            }
            (Self::Struct(children), DataType::Struct(fields))
                if children.len() == fields.len() =>
            {
                DataType::Struct(
                    fields
                        .iter()
                        .zip(children)
                        .map(|(input, child)| field(input, child))
                        .collect::<Result<Vec<_>, &'static str>>()?
                        .into(),
                )
            }
            (Self::List(child), DataType::List(input)) => DataType::List(field(input, child)?),
            (Self::Map { entries: child, .. }, DataType::Map(input, sorted)) => {
                DataType::Map(field(input, child)?, *sorted)
            }
            _ => return Err("Iceberg temporal writer input differs from its canonical type"),
        })
    }

    #[cfg(test)]
    pub(crate) fn materialize(
        &self,
        input: ArrayRef,
        path: &str,
        check_active: &mut impl FnMut() -> Result<(), ConnectorError>,
    ) -> Result<ArrayRef, ConnectorError> {
        self.materialize_with_allocation(input, path, check_active, &mut allocate_direct)
    }

    pub(crate) fn materialize_with_allocation(
        &self,
        input: ArrayRef,
        path: &str,
        check_active: &mut impl FnMut() -> Result<(), ConnectorError>,
        allocation: &mut Allocation<'_, ConnectorError>,
    ) -> Result<ArrayRef, ConnectorError> {
        self.convert(
            &input,
            path,
            None,
            &mut TemporalConversion {
                check_active,
                allocation,
                writing: false,
            },
        )
    }

    pub(crate) fn write_with_allocation(
        &self,
        input: &ArrayRef,
        path: &str,
        allocation: &mut Allocation<'_, ConnectorError>,
    ) -> Result<ArrayRef, ConnectorError> {
        self.convert(
            input,
            path,
            None,
            &mut TemporalConversion {
                check_active: &mut || Ok(()),
                allocation,
                writing: true,
            },
        )
    }

    fn convert(
        &self,
        input: &ArrayRef,
        path: &str,
        reachable: Option<&SelectionSet>,
        conversion: &mut TemporalConversion<'_, '_>,
    ) -> Result<ArrayRef, ConnectorError> {
        match self {
            Self::Identity => Ok(input.clone()),
            Self::Leaf(declaration) if conversion.writing => {
                write_leaf(input, *declaration, path, reachable, conversion)
            }
            Self::Leaf(declaration) => read_leaf(input, *declaration, path, reachable, conversion),
            Self::Struct(children) => {
                let array = input
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| layout_error(path))?;
                if array.num_columns() != children.len() {
                    return Err(layout_error(path));
                }
                (conversion.check_active)()?;
                let mut columns = reserve_vec(children.len(), conversion.allocation)?;
                let mut fields = reserve_vec(children.len(), conversion.allocation)?;
                for (ordinal, ((projection, column), field)) in children
                    .iter()
                    .zip(array.columns())
                    .zip(array.fields())
                    .enumerate()
                {
                    let column = if projection.is_identity() {
                        column.clone()
                    } else {
                        let child_path = format!("{path}.{}", field.name());
                        let rows =
                            child_rows(input, reachable, ordinal, 0..column.len(), conversion)?;
                        projection.convert(column, &child_path, Some(&rows), conversion)?
                    };
                    fields.push(projected_field(field, &column));
                    columns.push(column);
                }
                let array = StructArray::try_new_with_length(
                    Fields::from(fields),
                    columns,
                    array.nulls().cloned(),
                    array.len(),
                )
                .map_err(|error| layout_error_detail(path, error))?;
                Ok(Arc::new(array))
            }
            Self::List(element) => {
                let DataType::List(field) = input.data_type() else {
                    return Err(layout_error(path));
                };
                let array = input
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| layout_error(path))?;
                let child_path = format!("{path}.{}", field.name());
                let (offsets, span) =
                    trim_offsets(array.offsets(), array.values().len(), path, conversion)?;
                let rows = child_rows(input, reachable, 0, span.clone(), conversion)?;
                let original = array.values().slice(span.start, span.len());
                let values = element.convert(&original, &child_path, Some(&rows), conversion)?;
                let array = ListArray::try_new(
                    projected_field(field, &values),
                    offsets,
                    values,
                    array.nulls().cloned(),
                )
                .map_err(|error| layout_error_detail(path, error))?;
                Ok(Arc::new(array))
            }
            Self::Map {
                entries,
                check_keys,
            } => {
                let DataType::Map(field, sorted) = input.data_type() else {
                    return Err(layout_error(path));
                };
                let array = input
                    .as_any()
                    .downcast_ref::<MapArray>()
                    .ok_or_else(|| layout_error(path))?;
                let validate_keys = conversion.writing && *check_keys;
                if entries.is_identity() && !validate_keys {
                    return Ok(input.clone());
                }
                let child_path = format!("{path}.{}", field.name());
                let (offsets, span) =
                    trim_offsets(array.offsets(), array.entries().len(), path, conversion)?;
                let rows = child_rows(input, reachable, 0, span.clone(), conversion)?;
                let original: ArrayRef = Arc::new(array.entries().slice(span.start, span.len()));
                let entries = entries.convert(&original, &child_path, Some(&rows), conversion)?;
                let entries_field = projected_field(field, &entries);
                let entries = entries
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| layout_error(path))?
                    .clone();
                let array = MapArray::try_new(
                    entries_field,
                    offsets,
                    entries,
                    array.nulls().cloned(),
                    *sorted,
                )
                .map_err(|error| layout_error_detail(path, error))?;
                if validate_keys {
                    validate_map_keys(&array, path, reachable)?;
                }
                Ok(Arc::new(array))
            }
        }
    }
}

fn struct_read_bytes(
    projection: &[TemporalReadProjection],
    array: &StructArray,
    rows: Range<usize>,
    path: &str,
    check_active: &mut impl FnMut() -> Result<(), ConnectorError>,
) -> Result<u128, ConnectorError> {
    if projection.len() != array.num_columns() {
        return Err(layout_error(path));
    }
    projection
        .iter()
        .zip(array.columns())
        .try_fold(0, |total, (child, array)| {
            Ok(total + child.additional_read_bytes(array, rows.clone(), path, check_active)?)
        })
}

fn child_span(
    offsets: &OffsetBuffer<i32>,
    rows: &Range<usize>,
    path: &str,
) -> Result<Range<usize>, ConnectorError> {
    let start = usize::try_from(offsets[rows.start]).map_err(|_| layout_error(path))?;
    let end = usize::try_from(offsets[rows.end]).map_err(|_| layout_error(path))?;
    Ok(start..end)
}

/// A borrowed output prefix may retain a whole child backing buffer. New
/// temporal buffers cover the prefix's child span and use its rebased offsets.
fn trim_offsets(
    offsets: &OffsetBuffer<i32>,
    child_len: usize,
    path: &str,
    conversion: &mut TemporalConversion<'_, '_>,
) -> Result<(OffsetBuffer<i32>, Range<usize>), ConnectorError> {
    let start = usize::try_from(offsets[0]).map_err(|_| layout_error(path))?;
    let end = usize::try_from(offsets.last()).map_err(|_| layout_error(path))?;
    if end < start || end > child_len {
        return Err(layout_error(path));
    }
    let span = start..end;
    if start == 0 {
        return Ok((offsets.clone(), span));
    }
    (conversion.check_active)()?;
    let mut rebased = reserve_vec(offsets.len(), conversion.allocation)?;
    for offset in offsets.chunks(256) {
        (conversion.check_active)()?;
        rebased.extend(offset.iter().map(|value| *value - offsets[0]));
    }
    Ok((OffsetBuffer::new(rebased.into()), span))
}

pub(crate) fn contains_temporal(ty: &Type) -> bool {
    match ty {
        Type::Primitive(primitive) => super::declaration(primitive).is_some(),
        Type::Struct(fields) => fields
            .fields()
            .iter()
            .any(|field| contains_temporal(&field.field_type)),
        Type::List(list) => contains_temporal(&list.element_field.field_type),
        Type::Map(map) => {
            contains_temporal(&map.key_field.field_type)
                || contains_temporal(&map.value_field.field_type)
        }
        Type::Variant(_) => false,
    }
}

fn validate_map_keys(
    map: &MapArray,
    path: &str,
    reachable: Option<&SelectionSet>,
) -> Result<(), ConnectorError> {
    let keys =
        normalize_key_floats(map.keys()).map_err(|error| layout_error_detail(path, error))?;
    let converter = RowConverter::new(vec![SortField::new(keys.data_type().clone())])
        .map_err(|error| layout_error_detail(path, error))?;
    let encoded = converter
        .convert_columns(&[keys])
        .map_err(|error| layout_error_detail(path, error))?;
    let offsets = map.value_offsets();
    let mut seen = HashSet::new();
    for row in 0..map.len() {
        if map.is_null(row) || reachable.is_some_and(|reachable| !reachable.contains(row)) {
            continue;
        }
        seen.clear();
        for key in offsets[row] as usize..offsets[row + 1] as usize {
            if !seen.insert(encoded.row(key)) {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::InvalidRequest,
                    format!(
                        "Iceberg write field `{path}` has duplicate MAP keys at row {row} after temporal assignment"
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// Arrow Row equality is byte equality. Match the engine's SQL float equality
/// for signed zero and NaN before using it on nested physical storage keys.
fn normalize_key_floats(array: &ArrayRef) -> Result<ArrayRef, arrow::error::ArrowError> {
    match array.data_type() {
        DataType::Float32 => {
            let array = array
                .as_any()
                .downcast_ref::<Float32Array>()
                .expect("bound float32");
            Ok(Arc::new(Float32Array::from_iter(array.iter().map(
                |value| {
                    value.map(|value| {
                        if value == 0.0 {
                            0.0
                        } else if value.is_nan() {
                            f32::NAN
                        } else {
                            value
                        }
                    })
                },
            ))))
        }
        DataType::Float64 => {
            let array = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .expect("bound float64");
            Ok(Arc::new(Float64Array::from_iter(array.iter().map(
                |value| {
                    value.map(|value| {
                        if value == 0.0 {
                            0.0
                        } else if value.is_nan() {
                            f64::NAN
                        } else {
                            value
                        }
                    })
                },
            ))))
        }
        DataType::Struct(_) | DataType::List(_) | DataType::Map(_, _) => {
            let data = array.to_data();
            let children = data
                .child_data()
                .iter()
                .map(|child| {
                    normalize_key_floats(&make_array(child.clone())).map(|child| child.to_data())
                })
                .collect::<Result<Vec<_>, _>>()?;
            data.into_builder()
                .child_data(children)
                .build()
                .map(make_array)
        }
        _ => Ok(array.clone()),
    }
}

fn projected_field(field: &FieldRef, column: &ArrayRef) -> FieldRef {
    if field.data_type() == column.data_type() {
        return field.clone();
    }
    Arc::new(
        field
            .as_ref()
            .clone()
            .with_data_type(column.data_type().clone()),
    )
}

fn child_rows(
    input: &ArrayRef,
    reachable: Option<&SelectionSet>,
    ordinal: usize,
    span: Range<usize>,
    conversion: &mut TemporalConversion<'_, '_>,
) -> Result<SelectionSet, ConnectorError> {
    let resource = |error: novarocks_value_arrays::ValueError| {
        ConnectorError::new(ConnectorErrorKind::ResourceExhausted, error.to_string())
    };
    let check_active = &mut *conversion.check_active;
    check_active()?;
    let mut rows =
        SelectionSet::try_new_with_allocation(span.len(), conversion.allocation, &mut |_| {
            check_active()
        })
        .map_err(|error| match error {
            ValueFailure::Caller(error) => error,
            ValueFailure::Value(error) => resource(error),
        })?;
    let parents =
        (0..input.len()).filter(|row| reachable.is_none_or(|reachable| reachable.contains(*row)));
    visit_reachable_child_rows_observed(
        input,
        parents,
        &mut |_| check_active(),
        &mut |index, children| {
            if index == ordinal {
                for child in children {
                    let child = child
                        .checked_sub(span.start)
                        .ok_or_else(|| layout_error("nested temporal"))?;
                    rows.insert(child).map_err(resource)?;
                }
            }
            Ok(())
        },
    )
    .map_err(|error| match error {
        ValueFailure::Caller(error) => error,
        ValueFailure::Value(error) => layout_error_detail("nested temporal", error),
    })?;
    Ok(rows)
}

fn read_leaf(
    input: &ArrayRef,
    declaration: TemporalType,
    path: &str,
    reachable: Option<&SelectionSet>,
    conversion: &mut TemporalConversion<'_, '_>,
) -> Result<ArrayRef, ConnectorError> {
    if !super::matches_read_storage_layout(declaration, input.data_type()) {
        return Err(layout_error(path));
    }
    macro_rules! read_storage {
        ($array:ty) => {{
            let array = input
                .as_any()
                .downcast_ref::<$array>()
                .ok_or_else(|| layout_error(path))?;
            &array.values()[..]
        }};
    }
    let storage = match declaration {
        TemporalType::Time(_) => read_storage!(Time64MicrosecondArray),
        TemporalType::Timestamp(precision) | TemporalType::TimestampWithTimeZone(precision) => {
            if precision.fits_microseconds() {
                read_storage!(TimestampMicrosecondArray)
            } else {
                read_storage!(TimestampNanosecondArray)
            }
        }
        _ => return Err(layout_error(path)),
    };
    let check_active = &mut *conversion.check_active;
    check_active()?;
    let mut value_at =
        |row| -> Result<Option<TemporalCarrier>, ConnectorError> {
            if row % 256 == 0 {
                check_active()?;
            }
            if input.is_null(row) {
                return Ok(None);
            }
            let storage = if reachable.is_some_and(|rows| !rows.contains(row)) {
                0
            } else {
                storage[row]
            };
            let value = super::from_storage(declaration, storage)
            .and_then(|value| value.to_carrier(declaration))
            .map_err(|error| ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                format!("Iceberg temporal field `{path}` is outside its SQL value range: {error}"),
            ))?;
            Ok(Some(value))
        };

    match declaration.carrier() {
        DataType::Int64 => {
            let mut values = reserve_vec(input.len(), conversion.allocation)?;
            for row in 0..input.len() {
                match value_at(row)? {
                    Some(TemporalCarrier::I64(value)) => values.push(value),
                    None => values.push(0),
                    _ => return Err(layout_error(path)),
                }
            }
            Ok(Arc::new(Int64Array::new(
                ScalarBuffer::from(values),
                input.nulls().cloned(),
            )))
        }
        DataType::FixedSizeBinary(width) => {
            let value_width = usize::try_from(width).map_err(|_| layout_error(path))?;
            let bytes = input
                .len()
                .checked_mul(value_width)
                .ok_or_else(temporal_layout_overflow)?;
            let mut values = reserve_vec(bytes, conversion.allocation)?;
            for row in 0..input.len() {
                match value_at(row)? {
                    Some(TemporalCarrier::Wide(value)) if value.len() == value_width => {
                        values.extend_from_slice(&value);
                    }
                    Some(TemporalCarrier::ZonedTimestamp(value)) if value.len() == value_width => {
                        values.extend_from_slice(&value);
                    }
                    None => values.resize(values.len() + value_width, 0),
                    _ => return Err(layout_error(path)),
                }
            }
            let array = FixedSizeBinaryArray::try_new(
                width,
                Buffer::from_vec(values),
                input.nulls().cloned(),
            )
            .map_err(|error| layout_error_detail(path, error))?;
            Ok(Arc::new(array))
        }
        _ => Err(layout_error(path)),
    }
}

fn storage_layout(declaration: TemporalType) -> DataType {
    match declaration {
        TemporalType::Time(_) => DataType::Time64(TimeUnit::Microsecond),
        TemporalType::Timestamp(precision) | TemporalType::TimestampWithTimeZone(precision) => {
            let unit = if precision.fits_microseconds() {
                TimeUnit::Microsecond
            } else {
                TimeUnit::Nanosecond
            };
            let zone = matches!(declaration, TemporalType::TimestampWithTimeZone(_))
                .then(|| "+00:00".into());
            DataType::Timestamp(unit, zone)
        }
        _ => unreachable!("only an Iceberg temporal primitive creates a storage projection"),
    }
}

fn write_leaf(
    input: &ArrayRef,
    declaration: TemporalType,
    path: &str,
    reachable: Option<&SelectionSet>,
    conversion: &mut TemporalConversion<'_, '_>,
) -> Result<ArrayRef, ConnectorError> {
    let prepared = PreparedTemporalArray::bind(declaration, input.as_ref(), true)
        .map_err(|error| layout_error_detail(path, error))?;
    let mut values = reserve_vec(input.len(), conversion.allocation)?;
    for row in 0..input.len() {
        if (row % 256) == 0 {
            (conversion.check_active)()?;
        }
        if input.is_null(row) || reachable.is_some_and(|reachable| !reachable.contains(row)) {
            values.push(0);
            continue;
        }
        let invalid = |error: &dyn std::fmt::Display| {
            ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                format!("Iceberg temporal field `{path}` cannot be written: {error}"),
            )
        };
        let value = prepared
            .value(row)
            .map_err(|error| invalid(&error))?
            .ok_or_else(|| layout_error(path))?;
        values.push(super::to_storage(declaration, value).map_err(|error| invalid(&error))?);
    }
    let values = ScalarBuffer::from(values);
    let nulls = input.nulls().cloned();
    Ok(match storage_layout(declaration) {
        DataType::Time64(TimeUnit::Microsecond) => {
            Arc::new(Time64MicrosecondArray::new(values, nulls)) as ArrayRef
        }
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            Arc::new(TimestampMicrosecondArray::new(values, nulls).with_timezone_opt(zone))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, zone) => {
            Arc::new(TimestampNanosecondArray::new(values, nulls).with_timezone_opt(zone))
        }
        _ => unreachable!("only an Iceberg temporal primitive creates a storage projection"),
    })
}

#[cfg(test)]
fn allocate_direct(_: Layout, allocate: &mut dyn FnMut() -> bool) -> Result<(), ConnectorError> {
    allocate();
    Ok(())
}

fn reserve_vec<T>(
    count: usize,
    allocation: &mut Allocation<'_, ConnectorError>,
) -> Result<Vec<T>, ConnectorError> {
    let mut values = Vec::new();
    let layout = Layout::array::<T>(count).map_err(|_| temporal_layout_overflow())?;
    if layout.size() == 0 {
        return Ok(values);
    }
    let mut reserved = None;
    let admission = allocation(layout, &mut || {
        assert!(
            reserved.is_none(),
            "one original temporal buffer allocation"
        );
        let result = values.try_reserve_exact(count);
        let succeeded = result.is_ok();
        reserved = Some(result);
        succeeded
    });
    if let Some(Err(error)) = reserved {
        return Err(ConnectorError::new(
            ConnectorErrorKind::ResourceExhausted,
            error.to_string(),
        ));
    }
    admission?;
    assert!(
        reserved.is_some(),
        "admitted temporal allocation ran its original step"
    );
    Ok(values)
}

fn temporal_layout_overflow() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::ResourceExhausted,
        "Iceberg temporal buffer size exceeds its addressable layout",
    )
}

fn layout_error(path: &str) -> ConnectorError {
    layout_error_detail(path, "the bound physical array has a different shape")
}

fn layout_error_detail(path: &str, detail: impl std::fmt::Display) -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::CorruptData,
        format!("Iceberg temporal field `{path}` cannot be projected: {detail}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::spec::{ListType, MapType, NestedField, PrimitiveType};
    use arrow::{array::Int32Array, buffer::OffsetBuffer, datatypes::Field};
    use novarocks_type_contract::{TemporalMicros, TemporalValue, TimeZoneKey};

    #[test]
    fn temporal_projection_reads_compact_aliases_and_rejects_unrepresentable_raw_zoned_values() {
        let compact = TemporalReadProjection::from_type(&Type::Primitive(PrimitiveType::Timestamp));
        let array: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![Some(-1), None]));
        let projected = compact
            .materialize(array.clone(), "compact", &mut || Ok(()))
            .unwrap();
        assert!(Arc::ptr_eq(&array, &projected));

        let zoned = TemporalReadProjection::from_type(&Type::Primitive(PrimitiveType::Timestamptz));
        let array: ArrayRef =
            Arc::new(TimestampMicrosecondArray::from(vec![Some(-1), None]).with_timezone_utc());
        let projected = zoned.materialize(array, "zoned", &mut || Ok(())).unwrap();
        let declaration = super::super::declaration(&PrimitiveType::Timestamptz).unwrap();
        let values = PreparedTemporalArray::bind(declaration, projected.as_ref(), true).unwrap();
        assert_eq!(
            values.value(0).unwrap(),
            Some(TemporalValue::TimestampWithTimeZone {
                instant: TemporalMicros::whole_micros(-1),
                zone: TimeZoneKey::UTC,
            })
        );
        assert_eq!(values.value(1).unwrap(), None);
        let too_wide: ArrayRef = Arc::new(
            TimestampMicrosecondArray::from(vec![(1_i64 << 51) * 1_000]).with_timezone_utc(),
        );
        assert_eq!(
            zoned
                .materialize(too_wide, "zoned", &mut || Ok(()))
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::InvalidRequest,
        );
    }

    #[test]
    fn temporal_projection_admits_read_and_write_values_and_keeps_source_nulls() {
        let projection =
            TemporalReadProjection::from_type(&Type::Primitive(PrimitiveType::Timestamptz));
        let source =
            TimestampMicrosecondArray::from(vec![Some(14), Some(-1), None]).with_timezone_utc();
        let input: ArrayRef = Arc::new(source.slice(1, 2));
        let mut rejected = 0;
        let error = projection
            .materialize_with_allocation(
                input.clone(),
                "zoned",
                &mut || Ok(()),
                &mut |layout, _| {
                    assert_eq!(layout, Layout::array::<u8>(28).unwrap());
                    rejected += 1;
                    Err(ConnectorError::new(
                        ConnectorErrorKind::ResourceExhausted,
                        "denied",
                    ))
                },
            )
            .unwrap_err();
        assert_eq!(rejected, 1);
        assert_eq!(error.kind(), ConnectorErrorKind::ResourceExhausted);
        assert_eq!(error.message(), "denied");

        let canonical = projection
            .materialize(input.clone(), "zoned", &mut || Ok(()))
            .unwrap();
        let mut admitted = 0;
        let stored = projection
            .write_with_allocation(&canonical, "zoned", &mut |layout, allocate| {
                assert_eq!(layout, Layout::array::<i64>(2).unwrap());
                admitted += 1;
                assert!(allocate());
                Ok(())
            })
            .unwrap();
        assert_eq!(admitted, 1);
        let stored = stored
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(stored.value(0), -1);
        let input_nulls = input.nulls().unwrap();
        for nulls in [canonical.nulls().unwrap(), stored.nulls().unwrap()] {
            assert_eq!(nulls, input_nulls);
            assert!(nulls.buffer().ptr_eq(input_nulls.buffer()));
        }
    }

    #[test]
    fn temporal_projection_rejects_map_keys_collapsed_to_the_same_storage_value() {
        let map_type = Type::Map(MapType::new(
            NestedField::map_key_element(2, Type::Primitive(PrimitiveType::Timestamp)).into(),
            NestedField::map_value_element(3, Type::Primitive(PrimitiveType::Int), false).into(),
        ));
        let fields = Fields::from(vec![
            Arc::new(Field::new(
                "key",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
            )),
            Arc::new(Field::new("value", DataType::Int32, true)),
        ]);
        let entries = StructArray::new(
            fields.clone(),
            vec![
                Arc::new(TimestampMicrosecondArray::from(vec![0, 0])),
                Arc::new(Int32Array::from(vec![1, 2])),
            ],
            None,
        );
        let array: ArrayRef = Arc::new(MapArray::new(
            Arc::new(Field::new("entries", DataType::Struct(fields), false)),
            OffsetBuffer::new(vec![0, 2].into()),
            entries,
            None,
            false,
        ));
        let error = TemporalReadProjection::from_type(&map_type)
            .write_with_allocation(&array, "payload", &mut allocate_direct)
            .unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::InvalidRequest);
        assert!(error.message().contains("duplicate MAP keys"));
    }

    #[test]
    fn temporal_projection_only_copies_children_in_the_output_prefix() {
        let list_type = Type::List(ListType::new(
            NestedField::list_element(2, Type::Primitive(PrimitiveType::Timestamptz), false).into(),
        ));
        let values: ArrayRef = Arc::new(
            TimestampMicrosecondArray::from(vec![i64::MAX, -1, 0, i64::MAX]).with_timezone_utc(),
        );
        let source = ListArray::new(
            Arc::new(Field::new("item", values.data_type().clone(), true)),
            OffsetBuffer::new(vec![0, 1, 3, 4].into()),
            values,
            None,
        );
        let selected: ArrayRef = Arc::new(source.slice(1, 1));
        let mut layouts = Vec::new();
        let output = TemporalReadProjection::from_type(&list_type)
            .materialize_with_allocation(
                selected,
                "clock",
                &mut || Ok(()),
                &mut |layout, allocate| {
                    layouts.push(layout);
                    assert!(allocate());
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(
            layouts,
            [
                Layout::array::<i32>(2).unwrap(),
                Layout::array::<u64>(1).unwrap(),
                Layout::array::<u8>(28).unwrap(),
            ]
        );
        let list = output.as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(list.value_offsets(), &[0, 2]);
        assert_eq!(list.values().len(), 2);
        let ty = super::super::declaration(&PrimitiveType::Timestamptz).unwrap();
        let result = PreparedTemporalArray::bind(ty, list.values().as_ref(), true).unwrap();
        assert_eq!(
            result.value(0).unwrap(),
            Some(super::super::from_storage(ty, -1).unwrap())
        );
    }
}
