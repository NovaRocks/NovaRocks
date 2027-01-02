// SPDX-License-Identifier: Apache-2.0

//! Hive partition conversions do not all follow SQL CAST. In particular an
//! integer exceeding a decimal's precision produces NULL, while rescaling
//! between decimals fails on overflow.
use super::*;
use novarocks_functions::json_value::{java_double_decimal, java_real_decimal};

pub(super) fn fits(value: i64, target: Scalar) -> bool {
    match target {
        Scalar::Tinyint => i8::try_from(value).is_ok(),
        Scalar::Smallint => i16::try_from(value).is_ok(),
        Scalar::Integer => i32::try_from(value).is_ok(),
        Scalar::Bigint => true,
        _ => false,
    }
}

// For non-ORC files Hive parses small integer inputs as int, then narrows.
pub(super) fn parse_integer(text: &str, target: Scalar) -> Option<i64> {
    Some(match target {
        Scalar::Tinyint => i64::from(text.parse::<i32>().ok()? as i8),
        Scalar::Smallint => i64::from(text.parse::<i32>().ok()? as i16),
        Scalar::Integer => i64::from(text.parse::<i32>().ok()?),
        Scalar::Bigint => text.parse().ok()?,
        _ => return None,
    })
}

pub(super) fn exact_double(value: i64) -> Result<f64, Error> {
    // IntegerNumberToDoubleCoercer in Hive 484 uses this signed interval.
    if !(-(1_i64 << 52)..(1_i64 << 52)).contains(&value) {
        return Err(bad("Cannot read Hive integer as DOUBLE"));
    }
    Ok(value as f64)
}

pub(in crate::read) fn coefficient(bytes: &[u8]) -> Result<i128, Error> {
    let Some(first) = bytes.first() else {
        return Err(bad("Empty Parquet decimal"));
    };
    let fill = if first & 0x80 == 0 { 0 } else { 0xff };
    let mut number = [fill; 16];
    let excess = bytes.len().saturating_sub(16);
    if bytes[..excess].iter().any(|&b| b != fill) || (bytes[excess] ^ fill) & 0x80 != 0 {
        return Err(bad("Parquet decimal exceeds 128 bits"));
    }
    let used = &bytes[excess..];
    number[16 - used.len()..].copy_from_slice(used);
    Ok(i128::from_be_bytes(number))
}

/// HALF_UP on the magnitude, including negative midpoints. A floating
/// coefficient has at most 17 digits but its scale may exceed 38.
pub(super) fn decimal(value: i128, old_scale: i32, precision: u8, scale: u8) -> Option<i128> {
    if value == 0 {
        return Some(0);
    }
    let delta = i32::from(scale).checked_sub(old_scale)?;
    let value = if delta >= 0 {
        value.checked_mul(10i128.checked_pow(delta as u32)?)?
    } else if let Some(divisor) = 10i128.checked_pow(delta.unsigned_abs()) {
        let rounded = (value % divisor).unsigned_abs() >= divisor as u128 / 2;
        value / divisor + if rounded { value.signum() } else { 0 }
    } else {
        0
    };
    (value.unsigned_abs() < 10u128.pow(precision.into())).then_some(value)
}

pub(super) fn convert_decimal(
    value: Value<'_>,
    p: u8,
    s: u8,
) -> Result<Option<Value<'static>>, Error> {
    let (coefficient, old_scale) = match value {
        Value::Int(i) => return Ok(decimal(i.into(), 0, p, s).map(|v| Value::Decimal(v, s))),
        Value::Decimal(v, scale) => (v, scale.into()),
        Value::Real(v) if v.is_finite() => {
            let (c, d) = java_real_decimal(v);
            (c.into(), d)
        }
        Value::Double(v) => {
            let (c, d) =
                java_double_decimal(v).ok_or_else(|| bad("Non-finite Hive decimal input"))?;
            (c.into(), d)
        }
        _ => return Err(bad("Invalid Hive decimal input")),
    };
    let result =
        decimal(coefficient, old_scale, p, s).ok_or_else(|| bad("Hive decimal overflow"))?;
    Ok(Some(Value::Decimal(result, s)))
}
