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

use crate::kernel_control::internal;
use crate::kernel_input::EvaluationCheckpoints;
use crate::*;
use arrow_array::*;
use arrow_buffer::i256;
use arrow_schema::DataType;
pub fn integer(a: &dyn Array, row: usize) -> Result<i64, KernelFailure> {
    Ok(match a.data_type() {
        DataType::Int8 => down::<Int8Array>(a)?.value(row) as i64,
        DataType::Int16 => down::<Int16Array>(a)?.value(row) as i64,
        DataType::Int32 => down::<Int32Array>(a)?.value(row) as i64,
        DataType::Int64 => down::<Int64Array>(a)?.value(row),
        _ => return Err(internal("basic aggregate integer state differs")),
    })
}
/// A whole aggregate state/result overflows; this is not a promoted row error.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BasicNumericOverflow;
impl std::fmt::Display for BasicNumericOverflow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("decimal overflow")
    }
}
impl std::error::Error for BasicNumericOverflow {}
impl novarocks_failure_types::FailureProjection for BasicNumericOverflow {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        novarocks_failure_types::FailureProjection::failure_fact(
            &crate::DataFailureReason::NumericOutOfRange,
        )
    }
}
impl novarocks_failure_types::OuterFailureProjection for BasicNumericOverflow {}
pub fn numeric_overflow() -> KernelFailure {
    KernelFailure::from_domain(BasicNumericOverflow)
}
pub fn down<T: 'static>(a: &dyn Array) -> Result<&T, KernelFailure> {
    a.as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| internal("basic aggregate has a foreign carrier class"))
}
pub fn numeric(a: &dyn Array, row: usize) -> Result<f64, KernelFailure> {
    Ok(match a.data_type() {
        DataType::Int8 => down::<Int8Array>(a)?.value(row) as f64,
        DataType::Int16 => down::<Int16Array>(a)?.value(row) as f64,
        DataType::Int32 => down::<Int32Array>(a)?.value(row) as f64,
        DataType::Int64 => down::<Int64Array>(a)?.value(row) as f64,
        DataType::Float32 => down::<Float32Array>(a)?.value(row) as f64,
        DataType::Float64 => down::<Float64Array>(a)?.value(row),
        _ => return Err(internal("basic aggregate numeric carrier differs")),
    })
}
#[derive(Clone, Copy, Debug)]
pub enum BasicValue {
    Boolean(bool),
    Float(f64),
    Decimal128(i128, i8),
    Decimal256(i256, i8),
}
pub fn read_basic_value(
    a: &dyn Array,
    row: usize,
    w: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<BasicValue>, KernelFailure> {
    if row >= a.len() {
        return Err(internal(
            "basic aggregate source address is outside its carrier",
        ));
    }
    w.step()?;
    if a.is_null(row) {
        return Ok(None);
    }
    Ok(Some(match a.data_type() {
        DataType::Boolean => BasicValue::Boolean(down::<BooleanArray>(a)?.value(row)),
        DataType::Decimal128(_, scale) => {
            BasicValue::Decimal128(down::<Decimal128Array>(a)?.value(row), *scale)
        }
        DataType::Decimal256(_, scale) => {
            BasicValue::Decimal256(down::<Decimal256Array>(a)?.value(row), *scale)
        }
        _ => BasicValue::Float(numeric(a, row)?),
    }))
}
pub struct Decimal128AverageRounding {
    scale_delta: std::cmp::Ordering,
    factor: i128,
}

impl Decimal128AverageRounding {
    pub fn new(input_scale: i8, output_scale: i8) -> Result<Self, KernelFailure> {
        let diff = i32::from(output_scale) - i32::from(input_scale);
        Ok(Self {
            scale_delta: diff.cmp(&0),
            factor: 10i128
                .checked_pow(diff.unsigned_abs())
                .ok_or_else(numeric_overflow)?,
        })
    }

    pub fn finish(&self, sum: i128, count: i64) -> Result<i128, KernelFailure> {
        use std::cmp::Ordering;
        let scaled = match self.scale_delta {
            Ordering::Greater => sum.checked_mul(self.factor).ok_or_else(numeric_overflow)?,
            Ordering::Less => sum / self.factor,
            Ordering::Equal => sum,
        };
        Ok(round_i128(scaled, count))
    }
}

pub fn round_i128(sum: i128, count: i64) -> i128 {
    let divisor = count as i128;
    let mut q = sum / divisor;
    let r = sum % divisor;
    let abs_b = divisor.abs();
    let threshold = (abs_b >> 1) + (abs_b & 1);
    if r.abs() >= threshold {
        q += if (sum ^ divisor) < 0 { -1 } else { 1 };
    }
    q
}
