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
//! Original map stable insertion sorting and key/value List construction author.
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Decimal256Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, StringArray, StringViewArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};

use crate::largeint;
use arrow_schema::DataType;
use std::cmp::Ordering;

#[derive(Debug)]
pub enum MapProjectionFailure {
    Contract(novarocks_failure_types::BoundedDetail),
    UnsupportedKey(novarocks_failure_types::BoundedDetail),
    LargeIntWidth(std::array::TryFromSliceError),
}
impl MapProjectionFailure {
    fn contract(detail: impl std::fmt::Display) -> Self {
        Self::Contract(novarocks_failure_types::BoundedDetail::truncating_display(
            detail,
        ))
    }
}
impl std::fmt::Display for MapProjectionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Contract(detail) | Self::UnsupportedKey(detail) => f.write_str(detail.as_str()),
            Self::LargeIntWidth(cause) => write!(f, "map key LARGEINT decode failed: {cause}"),
        }
    }
}
impl std::error::Error for MapProjectionFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::LargeIntWidth(source) => Some(source),
            _ => None,
        }
    }
}
impl novarocks_failure_types::FailureProjection for MapProjectionFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact, FailureReason, domain};
        let code = match self {
            Self::Contract(_) => 225,
            Self::LargeIntWidth(_) => 226,
            Self::UnsupportedKey(_) => {
                return crate::DataFailureReason::InvalidValue.failure_fact();
            }
        };
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::KERNEL, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}
impl novarocks_failure_types::OuterFailureProjection for MapProjectionFailure {}
pub(crate) fn compare_keys_ordered(
    keys: &ArrayRef,
    left: usize,
    right: usize,
) -> Result<Ordering, MapProjectionFailure> {
    match (keys.is_null(left), keys.is_null(right)) {
        (true, true) => return Ok(Ordering::Equal),
        (true, false) => return Ok(Ordering::Less),
        (false, true) => return Ok(Ordering::Greater),
        (false, false) => {}
    }

    match keys.data_type() {
        DataType::Int8 => {
            let arr = keys.as_any().downcast_ref::<Int8Array>().unwrap();
            Ok(arr.value(left).cmp(&arr.value(right)))
        }
        DataType::Int16 => {
            let arr = keys.as_any().downcast_ref::<Int16Array>().unwrap();
            Ok(arr.value(left).cmp(&arr.value(right)))
        }
        DataType::Int32 => {
            let arr = keys.as_any().downcast_ref::<Int32Array>().unwrap();
            Ok(arr.value(left).cmp(&arr.value(right)))
        }
        DataType::Int64 => {
            let arr = keys.as_any().downcast_ref::<Int64Array>().unwrap();
            Ok(arr.value(left).cmp(&arr.value(right)))
        }
        DataType::Float32 => {
            let arr = keys.as_any().downcast_ref::<Float32Array>().unwrap();
            Ok(arr
                .value(left)
                .partial_cmp(&arr.value(right))
                .unwrap_or(Ordering::Equal))
        }
        DataType::Float64 => {
            let arr = keys.as_any().downcast_ref::<Float64Array>().unwrap();
            Ok(arr
                .value(left)
                .partial_cmp(&arr.value(right))
                .unwrap_or(Ordering::Equal))
        }
        DataType::Boolean => {
            let arr = keys.as_any().downcast_ref::<BooleanArray>().unwrap();
            Ok(arr.value(left).cmp(&arr.value(right)))
        }
        DataType::Utf8 => {
            let arr = keys.as_any().downcast_ref::<StringArray>().unwrap();
            Ok(arr.value(left).cmp(arr.value(right)))
        }
        DataType::Utf8View => {
            let arr = keys.as_any().downcast_ref::<StringViewArray>().unwrap();
            Ok(arr.value(left).cmp(arr.value(right)))
        }
        DataType::Date32 => {
            let arr = keys.as_any().downcast_ref::<Date32Array>().unwrap();
            Ok(arr.value(left).cmp(&arr.value(right)))
        }
        DataType::Decimal128(_, _) => {
            let arr = keys.as_any().downcast_ref::<Decimal128Array>().unwrap();
            Ok(arr.value(left).cmp(&arr.value(right)))
        }
        DataType::Decimal256(_, _) => {
            let arr = keys.as_any().downcast_ref::<Decimal256Array>().unwrap();
            Ok(arr.value(left).cmp(&arr.value(right)))
        }
        DataType::Timestamp(arrow_schema::TimeUnit::Second, None) => {
            let arr = keys
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .unwrap();
            Ok(arr.value(left).cmp(&arr.value(right)))
        }
        DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None) => {
            let arr = keys
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap();
            Ok(arr.value(left).cmp(&arr.value(right)))
        }
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None) => {
            let arr = keys
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            Ok(arr.value(left).cmp(&arr.value(right)))
        }
        DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, None) => {
            let arr = keys
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap();
            Ok(arr.value(left).cmp(&arr.value(right)))
        }
        DataType::FixedSizeBinary(width) if *width == largeint::LARGEINT_BYTE_WIDTH => {
            let arr = keys
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(|| {
                    MapProjectionFailure::contract(
                        "failed to downcast map key to FixedSizeBinaryArray",
                    )
                })?;
            let left_value = i128::from_be_bytes(
                arr.value(left)
                    .try_into()
                    .map_err(MapProjectionFailure::LargeIntWidth)?,
            );
            let right_value = i128::from_be_bytes(
                arr.value(right)
                    .try_into()
                    .map_err(MapProjectionFailure::LargeIntWidth)?,
            );
            Ok(left_value.cmp(&right_value))
        }
        other => Err(MapProjectionFailure::UnsupportedKey(
            novarocks_failure_types::BoundedDetail::truncating_display(format_args!(
                "map key ordered compare unsupported type: {other:?}"
            )),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projection_compares_both_signs_of_zero_as_equal() {
        let keys: ArrayRef = std::sync::Arc::new(Float64Array::from(vec![-0.0, 0.0]));
        for (left, right) in [(0, 1), (1, 0)] {
            assert_eq!(
                compare_keys_ordered(&keys, left, right).unwrap(),
                Ordering::Equal
            );
        }
    }
}
