// SPDX-License-Identifier: Apache-2.0

//! A leaf has two independently selected conversions. A conversion may
//! produce NULL without consuming another value from the dense stream.
mod coercion;
pub(super) mod numeric;
mod physical;
#[cfg(test)]
mod tests;

use super::{temporal::Zone, *};
use arrow_array::{ArrayRef, builder::*};
use novarocks_fs::{ParquetLeafColumn, ParquetLeafValues as Raw};
use novarocks_scalar_types::{
    TemporalCarrier, TemporalMicros, TemporalPrecision, TemporalType, TemporalValue,
};
use parquet::schema::types::ColumnDescriptor;
use physical::Physical;
use std::borrow::Cow;

fn bad(reason: &'static str) -> Error {
    Error::new(Kind::CorruptData, reason).with_public_failure_detail()
}

#[derive(Debug, PartialEq)]
enum Value<'a> {
    Bool(bool),
    Int(i64),
    Real(f32),
    Double(f64),
    Decimal(i128, u8),
    Text(Cow<'a, str>),
    Binary(&'a [u8]),
    Date(i32),
    Time(TemporalMicros),
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Leaf {
    file: Physical,
    read: Scalar,
    target: Scalar,
    definition: i16,
}

impl Leaf {
    /// Only a value-preserving read can compare the logical domain with
    /// physical statistics. The storage reader also checks the annotation,
    /// signedness and writer order of each endpoint before using it.
    pub(super) fn carries_domain(&self, ty: novarocks_connector_types::ConnectorValueType) -> bool {
        use Scalar::*;
        use novarocks_connector_types::ConnectorValueType as T;
        matches!(
            (self.file, self.read, self.target, ty),
            (Physical::Boolean, Boolean, Boolean, T::Boolean)
                | (Physical::Integer, Tinyint, Tinyint, T::TinyInt)
                | (Physical::Integer, Tinyint | Smallint, Smallint, T::SmallInt)
                | (
                    Physical::Integer,
                    Tinyint | Smallint | Integer,
                    Integer,
                    T::Integer
                )
                | (
                    Physical::Integer,
                    Tinyint | Smallint | Integer | Bigint,
                    Bigint,
                    T::BigInt
                )
                | (Physical::Date, Date, Date, T::Date)
                | (Physical::Bytes, String, String, T::Varchar)
        )
    }

    pub(super) fn bind(
        field: &ColumnDescriptor,
        read: Scalar,
        target: Scalar,
    ) -> Result<Self, Error> {
        Ok(Self {
            file: Physical::bind(field, read)?,
            read,
            target,
            definition: field.max_def_level(),
        })
    }

    pub(super) fn array(
        &self,
        column: &ParquetLeafColumn,
        rows: usize,
        minimum: i16,
        zone: Zone,
    ) -> Result<ArrayRef, Error> {
        let mut index = 0;
        let count = if self.definition == 0 {
            rows
        } else {
            column.definitions.len()
        };
        let values = (0..count)
            .filter(|&row| minimum == 0 || column.definitions[row] >= minimum)
            .map(|row| {
                if self.definition > 0 && column.definitions[row] < self.definition {
                    return Ok(None);
                }
                let value = self.file.decode(&column.values, index, self.read, zone)?;
                index += 1;
                if self.read == self.target {
                    Ok(Some(value))
                } else {
                    coercion::convert(value, self.target)
                }
            });
        let array = build(self.target, rows, values)?;
        if array.len() != rows {
            return Err(bad("Invalid Parquet leaf position count"));
        }
        Ok(array)
    }
}

fn build<'a>(
    target: Scalar,
    rows: usize,
    values: impl Iterator<Item = Result<Option<Value<'a>>, Error>>,
) -> Result<ArrayRef, Error> {
    use Value as V;
    macro_rules! build {
        ($builder:expr, $variant:pat => $value:expr) => {{
            let mut builder = $builder;
            for value in values {
                match value? {
                    Some($variant) => builder.append_value($value),
                    None => builder.append_null(),
                    _ => return Err(invalid()),
                }
            }
            Arc::new(builder.finish())
        }};
    }
    Ok(match target {
        Scalar::Boolean => build!(BooleanBuilder::with_capacity(rows),V::Bool(v)=>v),
        Scalar::Tinyint => build!(Int8Builder::with_capacity(rows),V::Int(v)=>v as i8),
        Scalar::Smallint => build!(Int16Builder::with_capacity(rows),V::Int(v)=>v as i16),
        Scalar::Integer => build!(Int32Builder::with_capacity(rows),V::Int(v)=>v as i32),
        Scalar::Bigint => build!(Int64Builder::with_capacity(rows),V::Int(v)=>v),
        Scalar::Float => build!(Float32Builder::with_capacity(rows),V::Real(v)=>v),
        Scalar::Double => build!(Float64Builder::with_capacity(rows),V::Double(v)=>v),
        Scalar::Decimal(p, s) => build!(Decimal128Builder::with_capacity(rows)
            .with_precision_and_scale(p,s as i8).map_err(|_|invalid())?,V::Decimal(n,_)=>n),
        Scalar::Date => build!(Date32Builder::with_capacity(rows),V::Date(day)=>day),
        Scalar::Binary => build!(BinaryViewBuilder::with_capacity(rows),V::Binary(bytes)=>bytes),
        Scalar::String | Scalar::Varchar(_) | Scalar::Char(_) => {
            build!(StringViewBuilder::with_capacity(rows),V::Text(s)=>s)
        }
        Scalar::Timestamp(3 | 6) => {
            build!(TimestampMicrosecondBuilder::with_capacity(rows),V::Time(t)=>t.micros())
        }
        Scalar::Timestamp(digits) => {
            let ty =
                TemporalType::Timestamp(TemporalPrecision::new(digits).map_err(|_| invalid())?);
            let mut builder = FixedSizeBinaryBuilder::with_capacity(rows, 12);
            for value in values {
                match value? {
                    Some(V::Time(t)) => {
                        let TemporalCarrier::Wide(bytes) = TemporalValue::Timestamp(t)
                            .to_carrier(ty)
                            .map_err(|_| invalid())?
                        else {
                            return Err(invalid());
                        };
                        builder.append_value(bytes).map_err(|_| invalid())?;
                    }
                    None => builder.append_null(),
                    _ => return Err(invalid()),
                }
            }
            Arc::new(builder.finish())
        }
    })
}
