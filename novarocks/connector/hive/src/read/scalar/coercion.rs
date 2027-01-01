// SPDX-License-Identifier: Apache-2.0

//! The intermediate value has already undergone the partition's file
//! conversion. Do not bypass it when the table type differs.
use super::*;
use novarocks_functions::{
    decimal_text::format_decimal_with_scale,
    json_value::{java_double_text, java_real_text},
};

pub(super) fn bounded(mut text: Cow<'_, str>, target: Scalar) -> Cow<'_, str> {
    let (Scalar::Varchar(width) | Scalar::Char(width)) = target else {
        return text;
    };
    let mut len = text
        .char_indices()
        .nth(width as usize)
        .map_or(text.len(), |(i, _)| i);
    if matches!(target, Scalar::Char(_)) {
        len = text[..len].trim_end_matches(' ').len();
    }
    match &mut text {
        Cow::Borrowed(s) => *s = &s[..len],
        Cow::Owned(s) => s.truncate(len),
    }
    text
}

pub(super) fn varchar(value: Value<'_>, target: Scalar) -> Result<Value<'_>, Error> {
    let text = match value {
        Value::Text(s) => return Ok(Value::Text(bounded(s, target))),
        Value::Binary(bytes) => {
            return Ok(Value::Text(bounded(String::from_utf8_lossy(bytes), target)));
        }
        Value::Bool(true) => "TRUE".into(),
        Value::Bool(false) => "FALSE".into(),
        Value::Int(n) => n.to_string(),
        Value::Real(v) => java_real_text(v).as_ref().to_owned(),
        Value::Double(v) => java_double_text(v).as_ref().to_owned(),
        Value::Decimal(n, s) => format_decimal_with_scale(n, s as i8),
        Value::Date(day) => temporal::date_text(day)?,
        Value::Time(t) => {
            return Ok(Value::Text(bounded(
                temporal::timestamp_text(t)?.into(),
                target,
            )));
        }
    };
    if let Scalar::Varchar(width) = target
        && text.len() > width as usize
    {
        return Err(bad("Hive value exceeds VARCHAR length"));
    }
    Ok(Value::Text(text.into()))
}

pub(super) fn convert(value: Value<'_>, target: Scalar) -> Result<Option<Value<'_>>, Error> {
    use Scalar::*;
    use Value as V;
    Ok(match (value, target) {
        (v, String | Varchar(_)) => Some(varchar(v, target)?),
        (V::Text(s), Char(_)) => Some(V::Text(bounded(s, target))),
        (V::Text(s), Boolean) => Some(V::Bool(
            !["", "false", "no", "0", "off"]
                .iter()
                .any(|v| s.eq_ignore_ascii_case(v)),
        )),
        (V::Text(s), Tinyint | Smallint | Integer | Bigint) => {
            numeric::parse_integer(&s, target).map(V::Int)
        }
        (V::Text(s), Float) => novarocks_functions::parse_java_real(&s).map(V::Real),
        (V::Text(s), Double) => novarocks_functions::parse_java_double(&s).map(V::Double),
        (V::Text(s), Date) => Some(V::Date(temporal::parse_date(&s)?)),
        (V::Text(s), Timestamp(p)) => temporal::parse_timestamp(&s, p)?.map(V::Time),
        (V::Time(t), Date) => Some(V::Date(temporal::day(t)?)),
        (V::Int(i), Smallint | Integer | Bigint) => Some(V::Int(i)),
        (V::Int(i), Double) => Some(V::Double(numeric::exact_double(i)?)),
        (V::Real(f), Double) => Some(V::Double(f.into())),
        (V::Double(f), Float) => Some(V::Real(f as f32)),
        (V::Decimal(n, s), Tinyint | Smallint | Integer | Bigint) => {
            let truncated = n / 10_i128.pow(s.into());
            i64::try_from(truncated)
                .ok()
                .filter(|&i| numeric::fits(i, target))
                .map(V::Int)
        }
        (V::Decimal(n, s), Float) => Some(V::Real(
            format_decimal_with_scale(n, s as i8)
                .parse()
                .map_err(|_| invalid())?,
        )),
        (V::Decimal(n, s), Double) => Some(V::Double(
            format_decimal_with_scale(n, s as i8)
                .parse()
                .map_err(|_| invalid())?,
        )),
        (v, Decimal(p, s)) => numeric::convert_decimal(v, p, s)?,
        _ => return Err(invalid()),
    })
}
