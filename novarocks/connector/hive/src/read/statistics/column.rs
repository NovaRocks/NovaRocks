// SPDX-License-Identifier: Apache-2.0

use super::*;
use novarocks_hive_metastore::{Bounds, Parameters, Values};

#[derive(Default, Clone, Debug)]
pub(super) struct Column {
    pub spark: bool,
    pub nulls: Option<i64>,
    pub distinct: Option<i64>,
    pub boolean: Option<(i64, i64)>,
    pub average: Option<f64>,
    pub range: Option<(Value, Value)>,
}

impl Column {
    pub(super) fn validate(&self, rows: Option<i64>) -> Result<(), Corruption> {
        let invalid_count = |n| n < 0 || rows.is_some_and(|r| n > r);
        if self.nulls.is_some_and(invalid_count) {
            return Err(Corruption("invalid null count"));
        }
        if self.distinct.is_some_and(|n| n < 0) {
            return Err(Corruption("negative distinct count"));
        }
        if let Some((t, f)) = self.boolean
            && (invalid_count(t) || invalid_count(f))
        {
            return Err(Corruption("invalid boolean count"));
        }
        if self.average.is_some_and(|v| !v.is_finite() || v < 0.) {
            return Err(Corruption("invalid average length"));
        }
        if let Some((lo, hi)) = &self.range
            && lo.try_compare_same_type(hi).is_some_and(|o| o.is_gt())
        {
            return Err(Corruption("minimum exceeds maximum"));
        }
        Ok(())
    }
}

fn integer(n: i64, ty: Scalar) -> Option<Value> {
    Some(match ty {
        Scalar::Bigint => Value::BigInt(n),
        Scalar::Integer => Value::Integer(n.clamp(i32::MIN as i64, i32::MAX as i64) as i32),
        Scalar::Smallint => Value::SmallInt(n.clamp(i16::MIN as i64, i16::MAX as i64) as i16),
        Scalar::Tinyint => Value::TinyInt(n.clamp(i8::MIN as i64, i8::MAX as i64) as i8),
        Scalar::Timestamp(_) => Value::TimestampMicros(n),
        _ => return None,
    })
}

fn floating(n: f64, ty: Scalar) -> Option<Value> {
    if !n.is_finite() {
        return None;
    }
    match ty {
        Scalar::Float => Some(Value::Real(n as f32)),
        Scalar::Double => Some(Value::Double(n)),
        _ => None,
    }
}

fn bounds<T: PartialOrd>(
    pair: Bounds<T>,
    convert: impl Fn(T) -> Option<Value>,
) -> Result<Option<(Value, Value)>, Corruption> {
    let Some((lo, hi)) = pair.low.zip(pair.high) else {
        return Ok(None);
    };
    if lo > hi {
        return Err(Corruption("minimum exceeds maximum"));
    }
    Ok(convert(lo).zip(convert(hi)))
}

pub(super) fn hms(raw: novarocks_hive_metastore::Column, ty: Scalar) -> Result<Column, Corruption> {
    let mut result = Column {
        nulls: (raw.nulls != -1).then_some(raw.nulls),
        distinct: raw.distinct,
        ..Column::default()
    };
    match raw.values {
        Values::Long(pair) => result.range = bounds(pair, |n| integer(n, ty))?,
        Values::Double(pair) => result.range = bounds(pair, |n| floating(n, ty))?,
        Values::DateDays(pair) => {
            result.range = bounds(pair, |n| {
                if ty == Scalar::Date {
                    i32::try_from(n).ok().map(Value::Date)
                } else {
                    None
                }
            })?
        }
        Values::TimestampSeconds(pair) => {
            result.range = bounds(pair, |n| {
                if matches!(ty, Scalar::Timestamp(_)) {
                    n.checked_mul(1_000_000).map(Value::TimestampMicros)
                } else {
                    None
                }
            })?
        }
        Values::Decimal(pair) => {
            if let Scalar::Decimal(p, s) = ty
                && let Some((lo, hi)) = pair.low.zip(pair.high)
            {
                let convert = |n: novarocks_hive_metastore::Decimal| -> Result<Value, Corruption> {
                    let raw = scalar::numeric::coefficient(&n.unscaled)
                        .map_err(|_| Corruption("invalid decimal coefficient"))?;
                    let unscaled =
                        partition::exact_decimal(&format!("{raw}e{}", -i32::from(n.scale)), p, s)
                            .ok_or(Corruption("decimal bound does not fit column"))?;
                    Ok(Value::Decimal {
                        unscaled,
                        precision: p,
                        scale: s as i8,
                    })
                };
                result.range = Some((convert(lo)?, convert(hi)?));
            }
        }
        Values::Boolean { trues, falses } => {
            if falses != -1 {
                result.boolean = Some((trues, falses))
            }
        }
        Values::String {
            max_length,
            average_length,
        }
        | Values::Binary {
            max_length,
            average_length,
        } => {
            if max_length < 0 {
                return Err(Corruption("negative maximum length"));
            }
            result.average = Some(average_length);
        }
    }
    Ok(result)
}

pub(super) fn spark(parameters: &Parameters, name: &str, ty: Scalar) -> Column {
    use Scalar::*;
    let get = |key: &str| {
        parameters
            .get(&format!("spark.sql.statistics.colStats.{name}.{key}"))
            .map(|s| s.as_str())
    };
    let count = |key| metastore::count(get(key)?);
    let real = |key| {
        novarocks_functions::parse_java_double(get(key)?).filter(|v| v.is_finite() && *v >= 0.)
    };
    let bound = |key| match ty {
        Tinyint | Smallint | Integer | Bigint => integer(count(key)?, ty),
        Float | Double => floating(real(key)?, ty),
        Decimal(p, s) => {
            let raw = get(key)?;
            if raw.ends_with("BD") {
                return None;
            }
            let unscaled = partition::exact_decimal(raw, p, s)?;
            (unscaled >= 0).then_some(Value::Decimal {
                unscaled,
                precision: p,
                scale: s as i8,
            })
        }
        Date => chrono::NaiveDate::parse_from_str(get(key)?, "%Y-%m-%d")
            .ok()
            .map(|day| {
                Value::Date(
                    (day - chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap()).num_days() as i32,
                )
            }),
        _ => None,
    };
    Column {
        spark: true,
        boolean: None,
        nulls: count("nullCount"),
        distinct: if matches!(ty, Boolean | Binary) {
            None
        } else {
            count("distinctCount")
        },
        average: if matches!(ty, Binary | Char(_) | Varchar(_) | String) {
            real("avgLen")
        } else {
            None
        },
        range: bound("min").zip(bound("max")),
    }
}
