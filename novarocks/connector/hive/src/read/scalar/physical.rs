// SPDX-License-Identifier: Apache-2.0

//! ParquetTypeTranslator and ColumnReaderFactory select the file conversion
//! before any Hive partition coercion. Legacy converted types also occur in
//! files with no LogicalType field.
use super::*;
use parquet::basic::{ConvertedType as C, LogicalType as L, TimeUnit, Type as P};
use parquet::schema::types::ColumnDescriptor;

#[derive(Clone, Copy, Debug)]
pub(super) enum Physical {
    Boolean,
    Integer,
    Float,
    Double,
    Bytes,
    Decimal(u8, u8),
    Date,
    Int96,
    Timestamp(TimeUnit, bool),
}

fn incompatible() -> Error {
    unavailable("Unsupported Hive type for Parquet column")
}

impl Physical {
    pub(super) fn bind(field: &ColumnDescriptor, read: Scalar) -> Result<Self, Error> {
        use Scalar::*;
        let ty = field.physical_type();
        let logical = field.logical_type_ref();
        let converted = field.converted_type();
        let integral = matches!(logical, Some(L::Integer(_)))
            || logical.is_none()
                && matches!(
                    converted,
                    C::NONE
                        | C::INT_8
                        | C::INT_16
                        | C::INT_32
                        | C::INT_64
                        | C::UINT_8
                        | C::UINT_16
                        | C::UINT_32
                        | C::UINT_64
                );
        let signed_bits = matches!(ty, P::INT32 | P::INT64) && integral;
        let timestamp = match logical {
            Some(L::Timestamp(ts)) => Some((ts.unit, ts.is_adjusted_to_u_t_c)),
            None => match converted {
                C::TIMESTAMP_MILLIS => Some((TimeUnit::MILLIS, true)),
                C::TIMESTAMP_MICROS => Some((TimeUnit::MICROS, true)),
                _ => None,
            },
            _ => None,
        };
        let decimal = if matches!(
            ty,
            P::INT32 | P::INT64 | P::BYTE_ARRAY | P::FIXED_LEN_BYTE_ARRAY
        ) && (converted == C::DECIMAL || matches!(logical, Some(L::Decimal(_))))
        {
            let (p, s) = match logical {
                Some(L::Decimal(d)) => (d.precision, d.scale),
                _ => (field.type_precision(), field.type_scale()),
            };
            if !(1..=38).contains(&p) || !(0..=p).contains(&s) {
                return Err(bad("Invalid Parquet decimal annotation"));
            }
            Some(Self::Decimal(p as u8, s as u8))
        } else {
            None
        };
        Ok(match (read, ty) {
            (Boolean, P::BOOLEAN) => Self::Boolean,
            (Tinyint | Smallint | Integer | Bigint, _)
                if matches!(decimal, Some(Self::Decimal(1..=18, 0))) =>
            {
                decimal.ok_or_else(incompatible)?
            }
            (Bigint, P::INT64)
                if timestamp.is_some()
                    || matches!(logical, Some(L::Time(_)))
                    || converted == C::TIME_MICROS =>
            {
                Self::Integer
            }
            (Tinyint | Smallint | Integer | Bigint | Double | String | Varchar(_), _)
                if signed_bits =>
            {
                Self::Integer
            }
            (Decimal(1..=18, _), P::INT32) if integral => Self::Integer,
            (Date, P::INT32)
                if integral || converted == C::DATE || matches!(logical, Some(L::Date)) =>
            {
                Self::Date
            }
            (Float | Double | String | Varchar(_), P::FLOAT) => Self::Float,
            (Double | String | Varchar(_), P::DOUBLE) => Self::Double,
            (Decimal(..) | String | Varchar(_), _) if decimal.is_some() => {
                decimal.ok_or_else(incompatible)?
            }
            (String | Varchar(_) | Char(_) | Binary, P::BYTE_ARRAY) => Self::Bytes,
            (String | Binary, P::FIXED_LEN_BYTE_ARRAY) if decimal.is_none() => Self::Bytes,
            (Timestamp(_) | String | Varchar(_), P::INT96) => Self::Int96,
            (Timestamp(_), P::INT64) => {
                let (unit, adjusted) = timestamp.ok_or_else(incompatible)?;
                Self::Timestamp(unit, adjusted)
            }
            _ => return Err(incompatible()),
        })
    }

    pub(super) fn decode(
        self,
        raw: &Raw,
        n: usize,
        read: Scalar,
        zone: Zone,
    ) -> Result<Value<'_>, Error> {
        use Scalar::*;
        let integer = || match raw {
            Raw::Int32(v) => Ok(i64::from(v[n])),
            Raw::Int64(v) => Ok(v[n]),
            _ => Err(invalid()),
        };
        let bytes = || match raw {
            Raw::Binary(v) => Ok(v[n].data()),
            Raw::Fixed(v) => Ok(v[n].data()),
            _ => Err(invalid()),
        };
        let value = match self {
            Self::Boolean => {
                let Raw::Boolean(values) = raw else {
                    return Err(invalid());
                };
                Value::Bool(values[n])
            }
            Self::Integer => Value::Int(integer()?),
            Self::Date => Value::Date(integer()? as i32),
            Self::Float => {
                let Raw::Float(v) = raw else {
                    return Err(invalid());
                };
                Value::Real(v[n])
            }
            Self::Double => {
                let Raw::Double(v) = raw else {
                    return Err(invalid());
                };
                Value::Double(v[n])
            }
            Self::Decimal(p, s) => {
                let value = match raw {
                    Raw::Int32(_) | Raw::Int64(_) => i128::from(integer()?),
                    _ => numeric::coefficient(bytes()?)?,
                };
                if value.unsigned_abs() >= 10u128.pow(p.into()) {
                    return Err(bad("Parquet value exceeds its declared decimal precision"));
                }
                Value::Decimal(value, s)
            }
            Self::Bytes => {
                let bytes = bytes()?;
                if read == Binary {
                    return Ok(Value::Binary(bytes));
                }
                let text = std::str::from_utf8(bytes)
                    .map_err(|_| bad("Invalid UTF-8 in Hive Parquet text"))?;
                return Ok(Value::Text(coercion::bounded(Cow::Borrowed(text), read)));
            }
            Self::Int96 => {
                let Raw::Int96(values) = raw else {
                    return Err(invalid());
                };
                let digits = if let Timestamp(p) = read { p } else { 9 };
                Value::Time(temporal::int96(values[n].data(), digits, zone)?)
            }
            Self::Timestamp(unit, adjusted) => {
                let Timestamp(digits) = read else {
                    return Err(invalid());
                };
                Value::Time(temporal::int64(integer()?, unit, adjusted, digits, zone)?)
            }
        };
        match (value, read) {
            (v, String | Varchar(_)) => coercion::varchar(v, read),
            (Value::Int(i), Double) => Ok(Value::Double(numeric::exact_double(i)?)),
            (Value::Real(f), Double) => Ok(Value::Double(f.into())),
            (Value::Int(i), Decimal(p, s)) => file_decimal(i.into(), 0, p, s),
            (Value::Decimal(n, old), Decimal(p, s)) => file_decimal(n, old, p, s),
            (Value::Decimal(n, 0), _) => file_integer(
                i64::try_from(n).map_err(|_| bad("Parquet integer overflow"))?,
                read,
            ),
            (Value::Int(i), _) => file_integer(i, read),
            (other, _) => Ok(other),
        }
    }
}

fn file_integer(i: i64, target: Scalar) -> Result<Value<'static>, Error> {
    if !numeric::fits(i, target) {
        return Err(bad("Parquet integer overflow"));
    }
    Ok(Value::Int(i))
}

fn file_decimal(n: i128, old: u8, p: u8, s: u8) -> Result<Value<'static>, Error> {
    numeric::decimal(n, old.into(), p, s)
        .map(|v| Value::Decimal(v, s))
        .ok_or_else(|| bad("Parquet decimal overflow"))
}
