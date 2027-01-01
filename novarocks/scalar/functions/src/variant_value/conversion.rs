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

//! Variant boundary conversions. The encoding plan keeps borrowed values and
//! writes their Parquet layout once, into the final owned envelope.

mod encode;
pub(crate) mod to_json;

pub(crate) use encode::encode_sql_row;

use crate::{KernelFailure, json_sql_selected::RowFailure, json_value::JsonError};
use novarocks_function_types::kernel_failure::{INVALID_CAST_ARGUMENT, INVALID_FUNCTION_ARGUMENT};
use novarocks_value_arrays::variant::{Primitive, VariantError, VariantRef};

pub(crate) fn bad_cast() -> RowFailure {
    RowFailure::Data {
        reason: INVALID_CAST_ARGUMENT,
        message: "Cannot cast Variant and the requested SQL value",
    }
}

fn duplicate_key() -> RowFailure {
    RowFailure::Data {
        reason: INVALID_FUNCTION_ARGUMENT,
        message: "Duplicate map keys are not allowed",
    }
}

impl From<VariantError> for RowFailure {
    fn from(value: VariantError) -> Self {
        Self::Outer(KernelFailure::from_domain(value))
    }
}

impl From<JsonError> for RowFailure {
    fn from(error: JsonError) -> Self {
        match error {
            JsonError::Host(cause) => Self::Outer(cause),
            other => Self::Outer(crate::kernel_control::internal(&other.to_string())),
        }
    }
}

impl From<crate::json_value::ObservedError<KernelFailure>> for RowFailure {
    fn from(error: crate::json_value::ObservedError<KernelFailure>) -> Self {
        match error {
            crate::json_value::ObservedError::Value(error) => error.into(),
            crate::json_value::ObservedError::Control(error) => error.into(),
        }
    }
}

pub(crate) fn primitive(root: VariantRef<'_>) -> Result<Primitive<'_>, RowFailure> {
    match root.value().kind() {
        novarocks_value_arrays::variant::ValueKind::Primitive(value) => {
            // Wide integers use every value of the 16-byte coefficient.
            if let Some((coefficient, scale, precision)) = decimal(value)
                && (scale > 38
                    || precision < 38
                        && coefficient.unsigned_abs() >= 10_u128.pow(u32::from(precision)))
            {
                return Err(
                    VariantError::Invalid("invalid Variant decimal scale or precision").into(),
                );
            }
            Ok(value)
        }
        _ => Err(bad_cast()),
    }
}

pub(crate) fn decimal(value: Primitive<'_>) -> Option<(i128, u8, u8)> {
    Some(match value {
        Primitive::Decimal4(value, scale) => (i128::from(value), scale, 9),
        Primitive::Decimal8(value, scale) => (i128::from(value), scale, 18),
        Primitive::Decimal16(value, scale) => (value, scale, 38),
        _ => return None,
    })
}

pub(crate) fn read_text(array: &dyn arrow_array::Array, row: usize) -> Result<&str, KernelFailure> {
    let any = array.as_any();
    if let Some(value) = any.downcast_ref::<arrow_array::StringArray>() {
        Ok(value.value(row))
    } else if let Some(value) = any.downcast_ref::<arrow_array::StringViewArray>() {
        Ok(value.value(row))
    } else {
        Err(crate::kernel_control::internal(
            "Variant cast lost its selected VARCHAR carrier",
        ))
    }
}
