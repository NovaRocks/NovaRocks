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
use arrow_array::{
    Array, BooleanArray, Decimal128Array, FixedSizeBinaryArray, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array,
};
use arrow_buffer::i256;
use arrow_schema::DataType;
use novarocks_scalar_types::DecimalOverflowPolicy;
/// Largest DECIMAL(38, s) magnitude, 10^38 - 1, as an unscaled value.
pub const MAX_DECIMAL38: i128 = 99_999_999_999_999_999_999_999_999_999_999_999_999;

/// How one SUM accumulates. An exact domain's result never depends on the
/// order of its inputs; an unordered one may round differently by order, so
/// its oracles fix the order or compare within a tolerance. This is the
/// owner's declaration; no host consults it yet.
#[allow(dead_code)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SumAccumulation {
    Exact,
    Unordered,
}

/// The selected input domain of one prepared SUM.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SumDomain {
    /// BOOLEAN, TINYINT .. BIGINT: i128 state, BIGINT result.
    Integer,
    /// LARGEINT: i256 state, LARGEINT result.
    LargeInt,
    /// DECIMAL(p, s) up to 128 bits: i256 state, DECIMAL(38, s) result.
    Decimal,
    /// FLOAT and DOUBLE: f64 state, DOUBLE result.
    Float,
}

impl SumDomain {
    #[allow(dead_code)]
    pub const fn accumulation(self) -> SumAccumulation {
        match self {
            Self::Float => SumAccumulation::Unordered,
            Self::Integer | Self::LargeInt | Self::Decimal => SumAccumulation::Exact,
        }
    }
}

/// The SUM owner authors numeric value failures at the actual operation.
/// Result overflow is required aggregate work, with no row-error channel.
#[derive(Debug)]
pub enum SumNumericFailure {
    ExactState,
    BigInt(std::num::TryFromIntError),
    LargeInt,
    Decimal38,
}
impl std::fmt::Display for SumNumericFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ExactState => "sum exact state overflow",
            Self::BigInt(_) => "sum result overflows BIGINT",
            Self::LargeInt => "sum result overflows LARGEINT",
            Self::Decimal38 => "sum result overflows DECIMAL(38)",
        })
    }
}
impl std::error::Error for SumNumericFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::BigInt(source) => Some(source),
            _ => None,
        }
    }
}
impl novarocks_failure_types::FailureProjection for SumNumericFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        DataFailureReason::NumericOutOfRange.failure_fact()
    }
}
impl novarocks_failure_types::OuterFailureProjection for SumNumericFailure {}
impl From<SumNumericFailure> for KernelFailure {
    fn from(source: SumNumericFailure) -> Self {
        Self::from_domain(source)
    }
}

/// One non-NULL input or merged state contribution.
#[derive(Clone, Copy, Debug)]
pub enum Contribution {
    Narrow(i128),
    Wide(i256),
    Float(f64),
}

pub fn downcast<T: 'static>(array: &dyn Array) -> Result<&T, KernelFailure> {
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| internal("SUM carrier has a foreign concrete array class"))
}

/// Read one update input value in the selected domain.
pub fn read_input(
    domain: SumDomain,
    array: &dyn Array,
    row: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<Contribution>, KernelFailure> {
    let within = row < array.len();
    work.step()?;
    if !within {
        return Err(internal("SUM selected address is outside its carrier"));
    }
    if array.is_null(row) {
        return Ok(None);
    }
    let value = match (domain, array.data_type()) {
        (SumDomain::Integer, DataType::Boolean) => {
            Contribution::Narrow(i128::from(downcast::<BooleanArray>(array)?.value(row)))
        }
        (SumDomain::Integer, DataType::Int8) => {
            Contribution::Narrow(i128::from(downcast::<Int8Array>(array)?.value(row)))
        }
        (SumDomain::Integer, DataType::Int16) => {
            Contribution::Narrow(i128::from(downcast::<Int16Array>(array)?.value(row)))
        }
        (SumDomain::Integer, DataType::Int32) => {
            Contribution::Narrow(i128::from(downcast::<Int32Array>(array)?.value(row)))
        }
        (SumDomain::Integer, DataType::Int64) => {
            Contribution::Narrow(i128::from(downcast::<Int64Array>(array)?.value(row)))
        }
        (SumDomain::LargeInt, DataType::FixedSizeBinary(16)) => {
            let bytes: [u8; 16] = downcast::<FixedSizeBinaryArray>(array)?
                .value(row)
                .try_into()
                .map_err(|_| internal("SUM LARGEINT value width differs"))?;
            Contribution::Wide(i256::from_i128(i128::from_be_bytes(bytes)))
        }
        (SumDomain::Decimal, DataType::Decimal128(..)) => Contribution::Wide(i256::from_i128(
            downcast::<Decimal128Array>(array)?.value(row),
        )),
        (SumDomain::Float, DataType::Float32) => {
            Contribution::Float(f64::from(downcast::<Float32Array>(array)?.value(row)))
        }
        (SumDomain::Float, DataType::Float64) => {
            Contribution::Float(downcast::<Float64Array>(array)?.value(row))
        }
        _ => return Err(internal("SUM input carrier differs from its domain")),
    };
    work.step()?;
    Ok(Some(value))
}

pub fn finish_bigint(sum: i128) -> Result<i64, KernelFailure> {
    i64::try_from(sum).map_err(|error| SumNumericFailure::BigInt(error).into())
}

pub fn finish_largeint(sum: i256) -> Result<[u8; 16], KernelFailure> {
    sum.to_i128()
        .map(i128::to_be_bytes)
        .ok_or_else(|| SumNumericFailure::LargeInt.into())
}

pub fn finish_decimal(
    sum: i256,
    policy: DecimalOverflowPolicy,
) -> Result<Option<i128>, KernelFailure> {
    if let Some(value) = sum
        .to_i128()
        .filter(|value| value.unsigned_abs() <= MAX_DECIMAL38 as u128)
    {
        return Ok(Some(value));
    }
    match policy {
        DecimalOverflowPolicy::ReportError => Err(SumNumericFailure::Decimal38.into()),
        DecimalOverflowPolicy::OutputNull => Ok(None),
    }
}
