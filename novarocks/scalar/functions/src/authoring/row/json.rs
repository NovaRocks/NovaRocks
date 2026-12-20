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

//! SQL JSON readers borrow already selected values. Parsing and rendering
//! observe progress through the very same checkpoints as argument access.

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray, NullArray,
};
use arrow_schema::DataType;
use novarocks_scalar_types::{
    CompileCheckpoints, NumberRef, TemporalType, ValueKind, ValueLogicalType,
};
use novarocks_value_arrays::{ByteLayout, access::BoundByteSource, decode::PreparedTemporalArray};

use crate::{
    FunctionValueType, KernelFailure,
    json_sql::{is_binary as binary, is_json, is_text},
    json_value::{JsonWork, Scalar},
    kernel_control::{compile_failure, internal, invalid},
    opaque_memory::{OpaqueReservation, OpaqueRetainedCharge},
    selected_copy::ByteViewOutputCharge,
};

use super::{
    RowInputs, RowWork, private,
    runtime::{Arguments, InputStorage, Inputs, Located, next_argument, validate_input},
    values::scratch,
};

/// The guard owns one intermediate result until its bytes have been consumed.
/// A transcode can hold a second guard while reading the first string.
pub struct JsonRowWork<'row, 'control> {
    work: &'row RowWork<'control>,
    charge: OpaqueRetainedCharge,
    output: Option<OpaqueReservation>,
}

impl<'control> RowWork<'control> {
    pub(super) fn json_charge(&self) -> Result<OpaqueRetainedCharge, KernelFailure> {
        OpaqueRetainedCharge::try_new(
            self.host
                .cloned()
                .ok_or_else(|| invalid("JSON operation requires an opaque allocation host"))?,
        )
    }

    pub fn json(&self) -> Result<JsonRowWork<'_, 'control>, KernelFailure> {
        Ok(JsonRowWork {
            work: self,
            charge: self.json_charge()?,
            output: None,
        })
    }
}

impl JsonWork for JsonRowWork<'_, '_> {
    type Reservation = OpaqueReservation;

    fn step(&mut self) -> Result<(), KernelFailure> {
        self.work.charge(1)
    }

    fn reserve(&mut self, bytes: usize) -> Result<Self::Reservation, KernelFailure> {
        self.work.checkpoints.borrow_mut().flush()?;
        self.charge
            .reserve_operation(bytes)
            .map_err(|cause| self.work.checkpoints.borrow_mut().refuse(cause))
    }

    fn reserve_output(&mut self, bytes: usize) -> Result<(), KernelFailure> {
        if self.output.is_some() {
            return Err(invalid("JSON guard already owns a result"));
        }
        self.output = Some(self.reserve(bytes)?);
        Ok(())
    }
}

/// A nominal SQL JSON document, never plain VARBINARY.
pub struct Json;
/// A declared legacy path. Its bytes cannot bind as JSON or VARBINARY.
pub struct JsonPath;
/// Text and binary parser inputs are scanned by the operation itself.
pub struct JsonText;
pub struct JsonBinary;
pub struct JsonScalar;
pub struct JsonArray;
pub struct JsonPairs;

pub enum JsonScalarValue<'batch> {
    Number(NumberRef<'batch>),
    Scalar(Scalar<'batch>),
}

fn unknown(ty: &FunctionValueType) -> bool {
    matches!(ty.value_type().kind(), ValueKind::Scalar(DataType::Null)) && ty.nullable()
}

fn downcast<T: Array + 'static>(array: &dyn Array) -> Result<&T, KernelFailure> {
    array
        .as_any()
        .downcast_ref()
        .ok_or_else(|| internal("invalid selected JSON input carrier"))
}

pub enum Reader<'a> {
    Unknown,
    Text(BoundByteSource<'a>),
    Bytes(&'a BinaryArray),
    View(&'a BinaryViewArray),
    Document(&'a LargeBinaryArray),
    Number(super::number::NumberReader<'a>),
    Boolean(&'a BooleanArray),
    TinyInt(&'a Int8Array),
    SmallInt(&'a Int16Array),
    Integer(&'a Int32Array),
    BigInt(&'a Int64Array),
    Real(&'a Float32Array),
    Double(&'a Float64Array),
    Date(&'a Date32Array),
    Decimal(&'a Decimal128Array, u8, u8),
    Temporal(PreparedTemporalArray<'a>, TemporalType),
}

impl<'a> Reader<'a> {
    fn bind(
        args: &mut Arguments<'a>,
        work: &RowWork<'_>,
    ) -> Result<Located<'a, Self>, KernelFailure> {
        work.charge(1)?;
        let (arg, ty) = next_argument(args)?;
        let array = arg.array().as_ref();
        let reader = match ty.value_type().kind() {
            ValueKind::Scalar(DataType::Null) => {
                downcast::<NullArray>(array)?;
                Self::Unknown
            }
            ValueKind::Scalar(DataType::Boolean) => Self::Boolean(downcast(array)?),
            ValueKind::Scalar(DataType::Int8) => Self::TinyInt(downcast(array)?),
            ValueKind::Scalar(DataType::Int16) => Self::SmallInt(downcast(array)?),
            ValueKind::Scalar(DataType::Int32) => Self::Integer(downcast(array)?),
            ValueKind::Scalar(DataType::Int64) => Self::BigInt(downcast(array)?),
            ValueKind::Scalar(DataType::Float32) => Self::Real(downcast(array)?),
            ValueKind::Scalar(DataType::Float64) => Self::Double(downcast(array)?),
            ValueKind::Scalar(DataType::Date32) => Self::Date(downcast(array)?),
            ValueKind::Scalar(DataType::Decimal128(p, s)) if *p <= 38 && *s >= 0 => {
                Self::Decimal(downcast(array)?, *p, *s as u8)
            }
            ValueKind::Nominal(ValueLogicalType::Number) => {
                Self::Number(super::number::NumberReader::bind(ty, array)?)
            }
            ValueKind::Nominal(ValueLogicalType::Json | ValueLogicalType::JsonPath) => {
                Self::Document(downcast(array)?)
            }
            ValueKind::Temporal(temporal) => Self::Temporal(
                PreparedTemporalArray::bind(*temporal, array, ty.nullable())
                    .map_err(|_| invalid("invalid JSON temporal input carrier"))?,
                *temporal,
            ),
            _ if is_text(ty) => Self::Text(
                BoundByteSource::bind(
                    arg.array(),
                    ByteLayout::from_data_type(ty.data_type())
                        .ok_or_else(|| invalid("invalid JSON text layout"))?,
                )
                .map_err(KernelFailure::from_domain)?,
            ),
            _ if binary(ty) && ty.data_type() == &DataType::BinaryView => {
                Self::View(downcast(array)?)
            }
            _ if binary(ty) => Self::Bytes(downcast(array)?),
            _ => return Err(invalid("unsupported JSON input domain")),
        };
        Ok(Located { arg, reader })
    }

    fn text(&self, row: usize) -> Result<Option<&'a str>, KernelFailure> {
        match self {
            Self::Unknown => Ok(None),
            Self::Text(array) => array.text(row).map_err(KernelFailure::from_domain),
            _ => Err(invalid("expected JSON text input")),
        }
    }

    fn bytes(&self, row: usize) -> Result<Option<&'a [u8]>, KernelFailure> {
        Ok(match self {
            Self::Unknown => None,
            Self::Document(array) => array.is_valid(row).then(|| array.value(row)),
            Self::Bytes(array) => array.is_valid(row).then(|| array.value(row)),
            Self::View(array) => array.is_valid(row).then(|| array.value(row)),
            _ => return Err(invalid("expected JSON document or binary input")),
        })
    }

    fn scalar(&self, row: usize) -> Result<Option<JsonScalarValue<'a>>, KernelFailure> {
        let scalar = match self {
            Self::Unknown => return Ok(None),
            Self::Text(array) => array
                .text(row)
                .map_err(KernelFailure::from_domain)?
                .map(Scalar::String),
            Self::Number(reader) => return Ok(reader.read(row)?.map(JsonScalarValue::Number)),
            Self::Temporal(array, ty) => array
                .value(row)
                .map_err(|_| invalid("invalid JSON temporal input"))?
                .map(|value| Scalar::Temporal { ty: *ty, value }),
            Self::Decimal(array, precision, scale) => {
                if array.is_null(row) {
                    return Ok(None);
                }
                let coefficient = array.value(row);
                <arrow_array::types::Decimal128Type as super::ScalarPrimitive>::check(
                    coefficient,
                    array.data_type(),
                )?;
                Some(Scalar::Decimal {
                    precision: *precision,
                    scale: *scale,
                    coefficient,
                })
            }
            Self::Boolean(array) => array
                .is_valid(row)
                .then(|| Scalar::Boolean(array.value(row))),
            Self::TinyInt(array) => array
                .is_valid(row)
                .then(|| Scalar::TinyInt(array.value(row))),
            Self::SmallInt(array) => array
                .is_valid(row)
                .then(|| Scalar::SmallInt(array.value(row))),
            Self::Integer(array) => array
                .is_valid(row)
                .then(|| Scalar::Integer(array.value(row))),
            Self::BigInt(array) => array
                .is_valid(row)
                .then(|| Scalar::BigInt(array.value(row))),
            Self::Real(array) => array.is_valid(row).then(|| Scalar::Real(array.value(row))),
            Self::Double(array) => array
                .is_valid(row)
                .then(|| Scalar::Double(array.value(row))),
            Self::Date(array) => array.is_valid(row).then(|| Scalar::Date(array.value(row))),
            _ => return Err(invalid("expected a JSON scalar input")),
        };
        Ok(scalar.map(JsonScalarValue::Scalar))
    }
}

macro_rules! unary {
    ($marker:ty, $value:ty, $accept:path, $read:ident) => {
        impl private::Inputs for $marker {}
        impl RowInputs for $marker {
            type Values<'batch, 'row, 'control: 'row> = Option<$value>;
        }
        impl Inputs for $marker {
            const JSON: bool = true;
            type Bound<'batch> = Located<'batch, Reader<'batch>>;

            fn validate(
                types: &mut dyn Iterator<Item = &FunctionValueType>,
                work: &mut CompileCheckpoints<'_>,
            ) -> Result<InputStorage, KernelFailure> {
                validate_input(types, work, |ty| unknown(ty) || $accept(ty))
            }

            fn bind<'batch>(
                args: &mut Arguments<'batch>,
                work: &RowWork<'_>,
            ) -> Result<Self::Bound<'batch>, KernelFailure> {
                Reader::bind(args, work)
            }

            fn read<'batch, 'row, 'control: 'row>(
                bound: &'row Self::Bound<'batch>,
                ordinal: usize,
                row: usize,
                work: &'row RowWork<'control>,
            ) -> Result<Option<$value>, KernelFailure> {
                work.charge(1)?;
                bound.reader.$read(bound.at(ordinal, row))
            }
        }
    };
}

fn is_path(ty: &FunctionValueType) -> bool {
    ty.logical_type() == ValueLogicalType::JsonPath
}
unary!(JsonPath, &'batch [u8], is_path, bytes);
unary!(JsonText, &'batch str, is_text, text);
unary!(JsonBinary, &'batch [u8], binary, bytes);
unary!(Json, &'batch [u8], is_json, bytes);
unary!(
    JsonScalar,
    JsonScalarValue<'batch>,
    crate::json_sql::supports_scalar_read,
    scalar
);

pub struct Group<'a> {
    readers: Vec<Located<'a, Reader<'a>>>,
    _charge: ByteViewOutputCharge,
}

/// Borrow a group repeatedly without collecting per-row members. Each read
/// charges one slot, including empty keys and SQL NULL values.
#[derive(Clone, Copy)]
pub struct JsonValues<'row, 'control> {
    readers: &'row [Located<'row, Reader<'row>>],
    keys: usize,
    ordinal: usize,
    row: usize,
    work: &'row RowWork<'control>,
}

impl<'row> JsonValues<'row, '_> {
    pub fn len(&self) -> usize {
        self.readers.len() - self.keys
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn key(&self, index: usize) -> Result<Option<&'row str>, KernelFailure> {
        self.work.charge(1)?;
        let key = self.readers[..self.keys]
            .get(index)
            .ok_or_else(|| invalid("JSON key index out of bounds"))?;
        key.reader.text(key.at(self.ordinal, self.row))
    }

    pub fn value(&self, index: usize) -> Result<Option<&'row [u8]>, KernelFailure> {
        self.work.charge(1)?;
        let item = self.readers[self.keys..]
            .get(index)
            .ok_or_else(|| invalid("JSON value index out of bounds"))?;
        item.reader.bytes(item.at(self.ordinal, self.row))
    }
}

fn validate_group(
    pairs: bool,
    types: &mut dyn Iterator<Item = &FunctionValueType>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<InputStorage, KernelFailure> {
    let (mut keys, mut values) = (0usize, 0usize);
    for ty in types {
        work.step().map_err(compile_failure)?;
        if pairs && values == 0 && is_text(ty) {
            keys += 1;
        } else if is_json(ty) {
            values += 1;
        } else {
            return Err(invalid("invalid JSON constructor argument order or domain"));
        }
    }
    if pairs && keys != values {
        return Err(invalid(
            "JSON object requires matching key and value groups",
        ));
    }
    Ok(InputStorage::Scratch)
}

macro_rules! group {
    ($marker:ty, $pairs:literal) => {
        impl private::Inputs for $marker {}
        impl RowInputs for $marker {
            type Values<'batch, 'row, 'control: 'row> = JsonValues<'row, 'control>;
        }
        impl Inputs for $marker {
            const JSON: bool = true;
            type Bound<'batch> = Group<'batch>;

            fn validate(
                types: &mut dyn Iterator<Item = &FunctionValueType>,
                work: &mut CompileCheckpoints<'_>,
            ) -> Result<InputStorage, KernelFailure> {
                validate_group($pairs, types, work)
            }

            fn bind<'batch>(
                args: &mut Arguments<'batch>,
                work: &RowWork<'_>,
            ) -> Result<Self::Bound<'batch>, KernelFailure> {
                let charge = ByteViewOutputCharge::new(work.host)?;
                let mut readers = scratch(args.values.len() - args.slot, &charge, work)?;
                while args.slot < args.values.len() {
                    readers.push(Reader::bind(args, work)?);
                }
                Ok(Group {
                    readers,
                    _charge: charge,
                })
            }

            fn read<'batch, 'row, 'control: 'row>(
                bound: &'row Self::Bound<'batch>,
                ordinal: usize,
                row: usize,
                work: &'row RowWork<'control>,
            ) -> Result<<Self as RowInputs>::Values<'batch, 'row, 'control>, KernelFailure> {
                Ok(JsonValues {
                    readers: &bound.readers,
                    keys: if $pairs { bound.readers.len() / 2 } else { 0 },
                    ordinal,
                    row,
                    work,
                })
            }
        }
    };
}

group!(JsonPairs, true);
group!(JsonArray, false);
