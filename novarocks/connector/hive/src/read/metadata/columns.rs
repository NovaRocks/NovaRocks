// SPDX-License-Identifier: Apache-2.0

//! Use the same key parser as name pruning. In particular, empty numeric
//! strings denote zero, and a literal backslash-N string is not a null.
use super::*;
use arrow_array::{
    BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int64Array, StringViewArray, TimestampMicrosecondArray,
};
use novarocks_connector_types::ConnectorValue as Value;
use novarocks_scalar_types::TemporalValue;

pub(super) fn array(field: &PhysicalType, values: &[String]) -> Result<ArrayRef, Error> {
    let ty = match *field {
        PhysicalType::Property => {
            return Ok(Arc::new(StringViewArray::from_iter_values(
                values.iter().map(String::as_str),
            )));
        }
        PhysicalType::Partition(ty) => ty,
        _ => return Err(invalid()),
    };
    macro_rules! parsed {
        ($pattern:pat => $value:expr) => {
            values
                .iter()
                .map(|raw| match partition::metadata_value(ty, raw)? {
                    None => Ok(None),
                    Some($pattern) => Ok(Some($value)),
                    Some(_) => Err(invalid()),
                })
                .collect::<Result<Vec<_>, Error>>()?
        };
    }
    Ok(match ty {
        Scalar::Boolean => Arc::new(BooleanArray::from(parsed!(Value::Boolean(v) => v))),
        Scalar::Tinyint => Arc::new(Int8Array::from(parsed!(Value::TinyInt(v) => v))),
        Scalar::Smallint => Arc::new(Int16Array::from(parsed!(Value::SmallInt(v) => v))),
        Scalar::Integer => Arc::new(Int32Array::from(parsed!(Value::Integer(v) => v))),
        Scalar::Bigint => Arc::new(Int64Array::from(parsed!(Value::BigInt(v) => v))),
        Scalar::Float => Arc::new(Float32Array::from(parsed!(Value::Real(v) => v))),
        Scalar::Double => Arc::new(Float64Array::from(parsed!(Value::Double(v) => v))),
        Scalar::Decimal(p, s) => Arc::new(
            Decimal128Array::from(parsed!(Value::Decimal { unscaled, .. } => unscaled))
                .with_precision_and_scale(p, s as i8)
                .map_err(|_| invalid())?,
        ),
        Scalar::Date => Arc::new(Date32Array::from(parsed!(Value::Date(v) => v))),
        Scalar::Timestamp(_) => Arc::new(TimestampMicrosecondArray::from(parsed!(
            Value::Temporal { value: TemporalValue::Timestamp(t), .. } => t.micros()
        ))),
        Scalar::Binary => Arc::new(BinaryViewArray::from_iter(
            parsed!(Value::Varbinary(v) => v),
        )),
        Scalar::String | Scalar::Varchar(_) | Scalar::Char(_) => {
            Arc::new(StringViewArray::from_iter(parsed!(Value::Varchar(v) => v)))
        }
    })
}
