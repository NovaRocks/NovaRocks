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

//! Iceberg equality-delete decoding and row visibility.
//!
//! Equality delete files are Iceberg physical facts.  The connector owns their
//! parquet decoding, field-ID matching, and scalar-key comparison; consumers
//! receive only the resulting row visibility decision.

use crate::delete_file::{IcebergDeleteFileSpec, IcebergFileContent, IcebergFileFormat};
use arrow::array::{
    Array, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array, Int8Array,
    Int16Array, Int32Array, Int64Array, RecordBatch, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
};
use arrow::datatypes::{DataType, Field, SchemaRef, TimeUnit};
use novarocks_fs::{FileProjection, FileReadContext, FsAccessHandle};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

/// The equality-delete files among `specs`, each checked to be one whole
/// Parquet file before any of them is read.
fn equality_specs(specs: &[IcebergDeleteFileSpec]) -> Result<Vec<&IcebergDeleteFileSpec>, String> {
    specs
        .iter()
        .filter(|spec| spec.file_content == IcebergFileContent::EqualityDeletes)
        .map(|spec| {
            if spec.file_format != IcebergFileFormat::Parquet
                || spec.content_offset.is_some()
                || spec.content_size_in_bytes.is_some()
            {
                return Err(format!(
                    "iceberg equality-delete file {} has unsupported physical layout",
                    spec.path
                ));
            }
            Ok(spec)
        })
        .collect()
}

fn parse_parquet_field_id(field: &Field) -> Result<Option<i32>, String> {
    let Some(raw) = field.metadata().get(PARQUET_FIELD_ID_META_KEY) else {
        return Ok(None);
    };
    raw.parse::<i32>().map(Some).map_err(|error| {
        format!(
            "invalid parquet field_id metadata: field={} key={} value={} error={}",
            field.name(),
            PARQUET_FIELD_ID_META_KEY,
            raw,
            error
        )
    })
}

fn array_as<T: 'static>(array: &dyn Array) -> Result<&T, String> {
    array.as_any().downcast_ref::<T>().ok_or_else(|| {
        format!(
            "array downcast failed for equality-delete filtering: {:?}",
            array.data_type()
        )
    })
}

/// A stored record and a borrowed row differ only in where their bytes live.
/// Float bits have already been normalized by the time a part is hashed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub(crate) enum EqualityPart<B> {
    Null,
    Boolean(bool),
    Int(i32),
    Long(i64),
    Float(u32),
    Double(u64),
    Decimal(i128),
    Uuid(u128),
    String(B),
    Binary(B),
}

pub(crate) type BorrowedPart<'a> = EqualityPart<&'a [u8]>;

enum EqualityColumn<'a> {
    Bytes(novarocks_value_arrays::access::ByteSource<'a>, bool),
    Scalar(&'a dyn Array, &'a crate::iceberg::spec::PrimitiveType),
}

/// One scratch row per binding and batch, shared by all scopes and endpoints.
pub(crate) struct EqualityRows<'a> {
    columns: Vec<EqualityColumn<'a>>,
    parts: Vec<BorrowedPart<'a>>,
}

impl EqualityRows<'_> {
    pub(crate) fn key(&mut self, row: usize) -> Result<&[BorrowedPart<'_>], String> {
        self.parts.clear();
        for column in &self.columns {
            let part = match column {
                EqualityColumn::Bytes(source, utf8) => {
                    match source.value(row).map_err(|error| error.to_string())? {
                        None => EqualityPart::Null,
                        Some(bytes) if *utf8 => {
                            std::str::from_utf8(bytes).map_err(|error| error.to_string())?;
                            EqualityPart::String(bytes)
                        }
                        Some(bytes) => EqualityPart::Binary(bytes),
                    }
                }
                EqualityColumn::Scalar(array, ty) => canonical_equality_value(*array, row, ty)?,
            };
            self.parts.push(part);
        }
        Ok(&self.parts)
    }
}

#[cfg(test)]
fn owned_part(part: &BorrowedPart<'_>) -> Option<crate::delete_semantics::CanonicalScalar> {
    use crate::delete_semantics::CanonicalScalar as C;
    use EqualityPart as P;
    Some(match *part {
        P::Null => return None,
        P::Boolean(v) => C::Boolean(v),
        P::Int(v) => C::Int(v),
        P::Long(v) => C::Long(v),
        P::Float(v) => C::Float(v),
        P::Double(v) => C::Double(v),
        P::Decimal(v) => C::Decimal(v),
        P::Uuid(v) => C::Uuid(v),
        P::String(bytes) => C::String(std::str::from_utf8(bytes).expect("validated text").into()),
        P::Binary(bytes) => C::Binary(bytes.into()),
    })
}

/// Field/type-bound keys shared by all applications of one physical artifact.
#[cfg(test)]
pub(crate) type EqualityKey = Vec<Option<crate::delete_semantics::CanonicalScalar>>;

/// Owned by a split or one physical reader, never by a shared union.
pub(crate) struct EqualityColumnBinding {
    schema: SchemaRef,
    group: crate::delete_semantics::EqualityFieldGroup,
    indices: Box<[usize]>,
}
impl EqualityColumnBinding {
    pub(crate) fn bind(
        schema: SchemaRef,
        group: &crate::delete_semantics::EqualityFieldGroup,
    ) -> Result<Self, String> {
        Self::bind_with_type_validator(schema, group, validate_physical_equality_type)
    }

    /// Bind a page already materialized under its verified connector columns.
    /// This is not a physical Parquet artifact admission entry point.
    pub(crate) fn bind_materialized_page(
        schema: SchemaRef,
        group: &crate::delete_semantics::EqualityFieldGroup,
    ) -> Result<Self, String> {
        Self::bind_with_type_validator(schema, group, validate_materialized_equality_type)
    }

    fn bind_with_type_validator(
        schema: SchemaRef,
        group: &crate::delete_semantics::EqualityFieldGroup,
        validate_type: fn(&DataType, &crate::iceberg::spec::PrimitiveType) -> Result<(), String>,
    ) -> Result<Self, String> {
        let mut field_indices = std::collections::HashMap::new();
        for (index, field) in schema.fields().iter().enumerate() {
            if let Some(id) = parse_parquet_field_id(field)? {
                field_indices.entry(id).or_insert_with(Vec::new).push(index);
            }
        }
        let indices = group
            .fields()
            .iter()
            .map(|(id, ty)| {
                let index = match field_indices.get(id).map(Vec::as_slice) {
                    Some([index]) => *index,
                    _ => {
                        return Err(format!(
                            "Equality field ID {id} must bind exactly once in the projected batch"
                        ));
                    }
                };
                validate_type(schema.field(index).data_type(), ty)?;
                Ok(index)
            })
            .collect::<Result<Vec<_>, String>>()?
            .into_boxed_slice();
        Ok(Self {
            schema,
            group: group.clone(),
            indices,
        })
    }
    pub(crate) fn validate_schema(&self, schema: &SchemaRef) -> Result<(), String> {
        if std::sync::Arc::ptr_eq(&self.schema, schema) || self.schema == *schema {
            Ok(())
        } else {
            Err("Equality projected batch schema changed after column binding".to_string())
        }
    }
    #[cfg(test)]
    pub(crate) fn keys(&self, batch: &RecordBatch) -> Result<Vec<EqualityKey>, String> {
        self.validate_schema(&batch.schema())?;
        self.keys_after_schema_validation(batch)
    }
    /// The split validates its common schema once before invoking each group.
    #[cfg(test)]
    pub(crate) fn keys_after_schema_validation(
        &self,
        batch: &RecordBatch,
    ) -> Result<Vec<EqualityKey>, String> {
        let mut rows = self.rows_after_schema_validation(batch)?;
        (0..batch.num_rows())
            .map(|row| Ok(rows.key(row)?.iter().map(owned_part).collect()))
            .collect()
    }

    pub(crate) fn rows_after_schema_validation<'a>(
        &'a self,
        batch: &'a RecordBatch,
    ) -> Result<EqualityRows<'a>, String> {
        use crate::iceberg::spec::PrimitiveType as P;
        let mut columns = Vec::with_capacity(self.indices.len());
        for ((_, ty), &index) in self.group.fields().iter().zip(&self.indices) {
            let array = batch.column(index);
            columns.push(if matches!(ty, P::String | P::Binary) {
                let utf8 = matches!(ty, P::String);
                let source = crate::typed_read::output::byte_source(array, utf8)
                    .map_err(|error| error.to_string())?;
                EqualityColumn::Bytes(source, utf8)
            } else {
                EqualityColumn::Scalar(array.as_ref(), ty)
            });
        }
        Ok(EqualityRows {
            columns,
            parts: Vec::with_capacity(self.indices.len()),
        })
    }
}

#[cfg(test)]
pub(crate) fn bound_equality_keys(
    batch: &RecordBatch,
    group: &crate::delete_semantics::EqualityFieldGroup,
) -> Result<Vec<EqualityKey>, String> {
    EqualityColumnBinding::bind(batch.schema(), group)?.keys(batch)
}

fn validate_physical_equality_type(
    physical: &DataType,
    resolved: &crate::iceberg::spec::PrimitiveType,
) -> Result<(), String> {
    use crate::iceberg::spec::PrimitiveType as P;
    let valid = match (resolved, physical) {
        (P::Boolean, DataType::Boolean)
        | (P::Int, DataType::Int32)
        | (P::Long, DataType::Int32 | DataType::Int64)
        | (P::Float, DataType::Float32)
        | (P::Double, DataType::Float32 | DataType::Float64)
        | (P::Date, DataType::Date32)
        | (P::Time, DataType::Time64(TimeUnit::Microsecond))
        | (P::String, DataType::Utf8 | DataType::LargeUtf8)
        | (P::Binary, DataType::Binary | DataType::LargeBinary)
        | (P::Uuid, DataType::FixedSizeBinary(16))
        | (
            P::Timestamp | P::Timestamptz | P::TimestampNs | P::TimestamptzNs,
            DataType::Timestamp(_, _),
        ) => true,
        (P::Fixed(expected), DataType::FixedSizeBinary(actual)) => {
            i64::try_from(*expected).ok() == Some(i64::from(*actual))
        }
        (P::Decimal { precision, scale }, DataType::Decimal128(actual_precision, actual_scale)) => {
            u32::from(*actual_precision) <= *precision
                && i32::try_from(*scale).ok() == Some(i32::from(*actual_scale))
        }
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(format!(
            "Equality physical type {physical:?} does not match resolved Iceberg type {resolved:?}"
        ))
    }
}

fn validate_materialized_equality_type(
    materialized: &DataType,
    resolved: &crate::iceberg::spec::PrimitiveType,
) -> Result<(), String> {
    use crate::iceberg::spec::PrimitiveType as P;
    if matches!(resolved, P::Int | P::Long)
        && matches!(materialized, DataType::Int8 | DataType::Int16)
    {
        return Ok(());
    }
    match (resolved, materialized) {
        (P::Timestamp | P::Timestamptz, DataType::Timestamp(TimeUnit::Microsecond, _))
        | (P::TimestampNs | P::TimestamptzNs, DataType::Timestamp(TimeUnit::Nanosecond, _)) => {
            Ok(())
        }
        (P::Timestamp | P::Timestamptz | P::TimestampNs | P::TimestamptzNs, _) => Err(format!(
            "Invalid materialized timestamp key type {materialized:?} for {resolved}"
        )),
        (P::String, DataType::Utf8View) | (P::Binary, DataType::BinaryView) => Ok(()),
        (P::String, DataType::Dictionary(keys, values))
            if **keys == DataType::Int32
                && matches!(values.as_ref(), DataType::Utf8 | DataType::Utf8View) =>
        {
            Ok(())
        }
        _ => validate_physical_equality_type(materialized, resolved),
    }
}

fn canonical_equality_value<'a>(
    array: &'a dyn Array,
    row: usize,
    ty: &crate::iceberg::spec::PrimitiveType,
) -> Result<BorrowedPart<'a>, String> {
    use crate::iceberg::spec::PrimitiveType as P;
    use EqualityPart as C;
    use arrow::array::{FixedSizeBinaryArray, Time64MicrosecondArray};
    if array.is_null(row) {
        return Ok(C::Null);
    }
    let invalid = || {
        format!(
            "Equality physical type {:?} does not match resolved Iceberg type {ty:?}",
            array.data_type()
        )
    };
    let value = match (ty, array.data_type()) {
        (P::Boolean, DataType::Boolean) => C::Boolean(array_as::<BooleanArray>(array)?.value(row)),
        (P::Int, DataType::Int8) => C::Int(i32::from(array_as::<Int8Array>(array)?.value(row))),
        (P::Int, DataType::Int16) => C::Int(i32::from(array_as::<Int16Array>(array)?.value(row))),
        (P::Int, DataType::Int32) => C::Int(array_as::<Int32Array>(array)?.value(row)),
        (P::Long, DataType::Int8) => C::Long(i64::from(array_as::<Int8Array>(array)?.value(row))),
        (P::Long, DataType::Int16) => C::Long(i64::from(array_as::<Int16Array>(array)?.value(row))),
        (P::Long, DataType::Int32) => C::Long(i64::from(array_as::<Int32Array>(array)?.value(row))),
        (P::Long, DataType::Int64) => C::Long(array_as::<Int64Array>(array)?.value(row)),
        (P::Date, DataType::Date32) => C::Int(array_as::<Date32Array>(array)?.value(row)),
        (P::Time, DataType::Time64(TimeUnit::Microsecond)) => {
            C::Long(array_as::<Time64MicrosecondArray>(array)?.value(row))
        }
        (P::Float, DataType::Float32) => {
            let value = array_as::<Float32Array>(array)?.value(row);
            C::Float(if value.is_nan() {
                f32::NAN.to_bits()
            } else {
                value.to_bits()
            })
        }
        (P::Double, DataType::Float32 | DataType::Float64) => {
            let value = match array.data_type() {
                DataType::Float32 => f64::from(array_as::<Float32Array>(array)?.value(row)),
                _ => array_as::<Float64Array>(array)?.value(row),
            };
            C::Double(if value.is_nan() {
                f64::NAN.to_bits()
            } else {
                value.to_bits()
            })
        }
        (P::Fixed(length), DataType::FixedSizeBinary(actual))
            if i64::try_from(*length).ok() == Some(i64::from(*actual)) =>
        {
            C::Binary(array_as::<FixedSizeBinaryArray>(array)?.value(row))
        }
        (P::Uuid, DataType::FixedSizeBinary(16)) => C::Uuid(u128::from_be_bytes(
            array_as::<FixedSizeBinaryArray>(array)?
                .value(row)
                .try_into()
                .map_err(|_| invalid())?,
        )),
        (P::Decimal { scale, .. }, DataType::Decimal128(_, actual))
            if i32::try_from(*scale).ok() == Some(i32::from(*actual)) =>
        {
            C::Decimal(array_as::<Decimal128Array>(array)?.value(row))
        }
        (
            P::Timestamp | P::Timestamptz | P::TimestampNs | P::TimestamptzNs,
            DataType::Timestamp(unit, _),
        ) => {
            let raw = match unit {
                TimeUnit::Second => array_as::<TimestampSecondArray>(array)?.value(row),
                TimeUnit::Millisecond => array_as::<TimestampMillisecondArray>(array)?.value(row),
                TimeUnit::Microsecond => array_as::<TimestampMicrosecondArray>(array)?.value(row),
                TimeUnit::Nanosecond => array_as::<TimestampNanosecondArray>(array)?.value(row),
            };
            let source = match unit {
                TimeUnit::Second => 1,
                TimeUnit::Millisecond => 1_000,
                TimeUnit::Microsecond => 1_000_000,
                TimeUnit::Nanosecond => 1_000_000_000,
            };
            let target = if matches!(ty, P::TimestampNs | P::TimestamptzNs) {
                1_000_000_000
            } else {
                1_000_000
            };
            C::Long(if source <= target {
                raw.checked_mul(target / source).ok_or_else(invalid)?
            } else {
                if raw % (source / target) != 0 {
                    return Err(invalid());
                }
                raw / (source / target)
            })
        }
        _ => return Err(invalid()),
    };
    Ok(value)
}

#[derive(Clone, Copy)]
pub(crate) struct DeleteReadOptions {
    pub sizing: novarocks_fs::ReaderSizing,
    pub options: novarocks_fs::FileReaderOptions,
    pub version: Option<crate::iceberg::spec::FormatVersion>,
}

#[cfg(test)]
impl From<novarocks_fs::ReaderSizing> for DeleteReadOptions {
    fn from(sizing: novarocks_fs::ReaderSizing) -> Self {
        Self {
            sizing,
            options: Default::default(),
            version: None,
        }
    }
}

/// Check the original declaration before Arrow loses the TIME adjustment flag
/// or maps both UUID and FIXED(16) to the same array type.
fn validate_delete_columns(
    schema: &parquet::schema::types::SchemaDescriptor,
    group: &crate::delete_semantics::EqualityFieldGroup,
    version: Option<crate::iceberg::spec::FormatVersion>,
) -> Result<(), novarocks_connector_types::ConnectorError> {
    use crate::iceberg::spec::{FormatVersion, PrimitiveType as P};
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
    use parquet::basic::{ConvertedType, LogicalType as L, TimeUnit as U, Type as Physical};
    for (id, ty) in group.fields() {
        let mut columns = schema.columns().iter().filter(|c| {
            let info = c.self_type().get_basic_info();
            info.has_id() && info.id() == *id
        });
        let invalid = || {
            super::corrupt_delete_content(format!(
                "Parquet equality delete field ID {id} must match the Iceberg declaration {ty}"
            ))
        };
        let column = columns.next().ok_or_else(invalid)?;
        if columns.next().is_some()
            || column.path().parts().len() != 1
            || column.max_rep_level() != 0
        {
            return Err(invalid());
        }
        let logical = column.logical_type_ref();
        let physical = column.physical_type();
        let valid = match ty {
            P::Time => physical == Physical::INT64 && logical == Some(&L::time(false, U::MICROS)),
            P::Timestamp | P::Timestamptz | P::TimestampNs | P::TimestamptzNs => {
                let instant = matches!(ty, P::Timestamptz | P::TimestamptzNs);
                if !instant
                    && physical == Physical::INT32
                    && (logical == Some(&L::Date)
                        || (logical.is_none() && column.converted_type() == ConvertedType::DATE))
                    && version == Some(FormatVersion::V3)
                {
                    return Err(ConnectorError::new(
                        ConnectorErrorKind::Unsupported,
                        format!(
                            "Historical date equality delete field ID {id} cannot be compared as {ty}"
                        ),
                    ));
                }
                let unit = if matches!(ty, P::TimestampNs | P::TimestamptzNs) {
                    U::NANOS
                } else {
                    U::MICROS
                };
                physical == Physical::INT64 && logical == Some(&L::timestamp(instant, unit))
            }
            P::Uuid => {
                physical == Physical::FIXED_LEN_BYTE_ARRAY
                    && column.type_length() == 16
                    && logical == Some(&L::Uuid)
            }
            P::Fixed(width) => {
                physical == Physical::FIXED_LEN_BYTE_ARRAY
                    && i32::try_from(*width) == Ok(column.type_length())
                    && logical.is_none()
                    && column.converted_type() == ConvertedType::NONE
            }
            _ => true,
        };
        if !valid {
            return Err(invalid());
        }
    }
    Ok(())
}

pub(crate) async fn visit_bound_equality_batches<F>(
    spec: &IcebergDeleteFileSpec,
    group: &crate::delete_semantics::EqualityFieldGroup,
    access: &FsAccessHandle,
    context: &FileReadContext,
    read: DeleteReadOptions,
    mut visit: impl FnMut(RecordBatch) -> F,
) -> Result<(), novarocks_connector_types::ConnectorError>
where
    F: std::future::Future<Output = Result<(), novarocks_connector_types::ConnectorError>>,
{
    equality_specs(std::slice::from_ref(spec))
        .map_err(crate::file_reader::corrupt_delete_content)?;
    let file = super::bind_sized(access, &spec.path, spec.length, context).await?;
    let projection = FileProjection::FieldIds(group.fields().iter().map(|(id, _)| *id).collect());
    let mut request = super::whole_file_request(file, projection.clone(), context.clone());
    request.sizing = read.sizing;
    request.options = read.options;
    let footer = novarocks_fs::read_parquet_footer_async(request)
        .await
        .map_err(super::map_file_error)?;
    validate_delete_columns(
        footer.metadata().file_metadata().schema_descr(),
        group,
        read.version,
    )?;
    let reader = novarocks_fs::open_footer_read(footer, projection, Default::default())
        .await
        .map_err(super::map_file_error)?;
    super::drain_batches(reader, context, |batch| visit(batch.batch))
        .await
        .map(|_| ())
}

#[cfg(test)]
#[path = "equality_delete/tests.rs"]
mod tests;
