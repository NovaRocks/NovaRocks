// SPDX-License-Identifier: Apache-2.0

//! Trino 484 parses names for pruning and prefilled row values separately.
use super::*;
use arrow_array::{
    ArrayRef, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, StringViewArray,
    TimestampMicrosecondArray, new_null_array,
};
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use novarocks_connector_types::ConnectorValue as Value;
use novarocks_scalar_types::{TemporalMicros, TemporalPrecision, TemporalType, TemporalValue};

const DEFAULT: &str = "__HIVE_DEFAULT_PARTITION__";

pub(crate) type KeyType = Scalar;

fn invalid_value() -> Error {
    Error::new(
        Kind::CorruptData,
        "HIVE_INVALID_PARTITION_VALUE: Invalid Hive partition key",
    )
    .with_public_failure_detail()
}

fn date(text: &str) -> Option<i32> {
    // HiveUtil.parseHiveDate also accepts a timestamp at midnight.
    let day = if text.contains(' ') {
        let time = ["%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S%.f"]
            .into_iter()
            .find_map(|pattern| NaiveDateTime::parse_from_str(text, pattern).ok())?;
        if time.time() != NaiveTime::MIN {
            return None;
        }
        time.date()
    } else {
        NaiveDate::parse_from_str(text, "%Y-%m-%d").ok()?
    };
    i32::try_from((day - NaiveDate::from_ymd_opt(1970, 1, 1)?).num_days()).ok()
}

// The metastore decimal suffix and exponent are accepted, but losing
// nonzero digits while changing the scale is a partition error.
pub(in crate::read) fn exact_decimal(raw: &str, p: u8, s: u8) -> Option<i128> {
    let raw = raw.strip_suffix("BD").unwrap_or(raw);
    let (base, exponent) = match raw.split_once(['E', 'e']) {
        None => (raw, 0),
        Some((mantissa, power)) => (mantissa, power.parse::<i32>().ok()?),
    };
    let unsigned = base.strip_prefix(['+', '-']).unwrap_or(base);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if whole.is_empty() && fraction.is_empty()
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let digits = format!("{whole}{fraction}");
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return Some(0);
    }
    let significant = digits.trim_end_matches('0');
    let shift = i64::from(exponent) + i64::from(s) - fraction.len() as i64
        + (digits.len() - significant.len()) as i64;
    if shift < 0 || significant.len() as i64 + shift > i64::from(p) {
        return None;
    }
    let n = significant.parse::<i128>().ok()? * 10i128.pow(shift as u32);
    Some(if base.starts_with('-') { -n } else { n })
}

impl Scalar {
    pub(super) fn bind(ty: &str) -> Result<Self, Error> {
        Self::parse(ty, "MILLISECONDS")?
            .ok_or_else(|| unavailable("Unsupported Hive partition type"))
    }

    fn partition_value(self, raw: &str) -> Result<Value, Error> {
        Ok(match self {
            Self::Boolean => Value::Boolean(if raw.eq_ignore_ascii_case("true") {
                true
            } else if raw.eq_ignore_ascii_case("false") {
                false
            } else {
                return Err(invalid_value());
            }),
            Self::Tinyint => Value::TinyInt(raw.parse().map_err(|_| invalid_value())?),
            Self::Smallint => Value::SmallInt(raw.parse().map_err(|_| invalid_value())?),
            Self::Bigint => Value::BigInt(raw.parse().map_err(|_| invalid_value())?),
            Self::Integer => Value::Integer(raw.parse().map_err(|_| invalid_value())?),
            Self::Float => {
                Value::Real(novarocks_functions::parse_java_real(raw).ok_or_else(invalid_value)?)
            }
            Self::Double => Value::Double(
                novarocks_functions::parse_java_double(raw).ok_or_else(invalid_value)?,
            ),
            Self::Decimal(p, s) => Value::Decimal {
                unscaled: exact_decimal(raw, p, s).ok_or_else(invalid_value)?,
                precision: p,
                scale: s as i8,
            },
            Self::Date => Value::Date(date(raw).ok_or_else(invalid_value)?),
            Self::Timestamp(3) => {
                let micros = temporal::partition_millis(raw)
                    .and_then(|v| v.checked_mul(1000))
                    .ok_or_else(invalid_value)?;
                Value::Temporal {
                    data_type: TemporalType::Timestamp(
                        TemporalPrecision::new(3).map_err(|_| invalid())?,
                    ),
                    value: TemporalValue::Timestamp(TemporalMicros::whole_micros(micros)),
                }
            }
            Self::Timestamp(_) => return Err(invalid()),
            Self::Binary => Value::Varbinary(raw.as_bytes().into()),
            Self::String => Value::Varchar(raw.into()),
            Self::Char(n) | Self::Varchar(n) => {
                let v = if matches!(self, Self::Char(_)) {
                    raw.trim_end_matches(' ')
                } else {
                    raw
                };
                if v.chars().count() > n as usize {
                    return Err(invalid_value());
                }
                Value::Varchar(v.into())
            }
        })
    }
    pub(super) fn candidate(self, raw: &str) -> Result<Option<Value>, Error> {
        if raw == DEFAULT {
            return Ok(None);
        }
        let text = match (self, raw) {
            (Self::Boolean, "") => "false",
            (
                Self::Bigint
                | Self::Integer
                | Self::Smallint
                | Self::Tinyint
                | Self::Double
                | Self::Float
                | Self::Decimal(..),
                "",
            ) => "0",
            _ => raw,
        };
        self.partition_value(text).map(Some)
    }
    pub(in crate::read) fn prefill(self, raw: &str) -> Result<Constant, Error> {
        if matches!(raw, DEFAULT | r"\N") {
            return Ok(Constant::Null(crate::columns::layout(&self.kind()?)?));
        }
        self.partition_value(raw).map(Constant::Value)
    }
}

#[derive(Debug)]
pub(crate) enum Constant {
    Null(DataType),
    Value(Value),
}

impl Constant {
    pub(in crate::read) fn repeat(&self, n: usize) -> Result<ArrayRef, Error> {
        Ok(match self {
            Self::Null(ty) => new_null_array(ty, n),
            Self::Value(Value::Boolean(v)) => Arc::new(BooleanArray::from(vec![*v; n])),
            Self::Value(Value::TinyInt(v)) => Arc::new(Int8Array::from_value(*v, n)),
            Self::Value(Value::SmallInt(v)) => Arc::new(Int16Array::from_value(*v, n)),
            Self::Value(Value::Real(v)) => Arc::new(Float32Array::from_value(*v, n)),
            Self::Value(Value::Double(v)) => Arc::new(Float64Array::from_value(*v, n)),
            Self::Value(Value::Decimal {
                unscaled,
                precision,
                scale,
            }) => Arc::new(
                Decimal128Array::from_value(*unscaled, n)
                    .with_precision_and_scale(*precision, *scale)
                    .map_err(|_| invalid_value())?,
            ),
            Self::Value(Value::Temporal {
                value: TemporalValue::Timestamp(t),
                ..
            }) => Arc::new(TimestampMicrosecondArray::from_value(t.micros(), n)),
            Self::Value(Value::Varbinary(v)) => Arc::new(BinaryViewArray::from_iter_values(
                std::iter::repeat_n(v.as_ref(), n),
            )),
            Self::Value(Value::Date(day)) => Arc::new(Date32Array::from_value(*day, n)),
            Self::Value(Value::BigInt(v)) => Arc::new(Int64Array::from_value(*v, n)),
            Self::Value(Value::Integer(v)) => Arc::new(Int32Array::from_value(*v, n)),
            Self::Value(Value::Varchar(v)) => Arc::new(StringViewArray::from_iter_values(
                std::iter::repeat_n(v.as_ref(), n),
            )),
            Self::Value(_) => return Err(invalid()),
        })
    }
}
