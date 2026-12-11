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
//! Exact-value IN runtime filters.
//!
//! Responsibilities:
//! - Stores typed IN-filter values and probes rows via exact set-membership semantics.
//! - Provides local filter sets keyed by expr id for fast probe-time lookup.
//!
//! Key exported interfaces:
//! - Types: `RuntimeInFilter`.
//!
//! Current limitations:
//! - Implements only the execution semantics currently wired by novarocks plan lowering and pipeline builder.
//! - Unsupported states should be surfaced as explicit runtime errors instead of fallback behavior.

use arrow::array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use arrow::compute::filter_record_batch;
use arrow::datatypes::DataType;
use hashbrown::HashSet;

use crate::exec::chunk::Chunk;
use crate::exec::min_max_predicate::MinMaxPredicateValue;
use novarocks_functions::largeint;
use novarocks_local_program::SlotId;

#[derive(Clone, Debug)]
/// Typed IN runtime filter storing exact candidate values for one expression.
pub struct RuntimeInFilter {
    filter_id: i32,
    slot_id: SlotId,
    values: RuntimeInFilterValues,
}

#[derive(Clone, Debug)]
pub(in crate::exec::runtime_filter) enum RuntimeInFilterValues {
    Int8(HashSet<i8>),
    Int16(HashSet<i16>),
    Int32(HashSet<i32>),
    Int64(HashSet<i64>),
    LargeInt(HashSet<i128>),
    Float32(HashSet<u32>),
    Float64(HashSet<u64>),
    Bool(HashSet<bool>),
    Utf8(HashSet<String>),
    Date32(HashSet<i32>),
    TimestampSecond(HashSet<i64>),
    TimestampMillisecond(HashSet<i64>),
    TimestampMicrosecond(HashSet<i64>),
    TimestampNanosecond(HashSet<i64>),
    Decimal128 {
        values: HashSet<i128>,
        precision: u8,
        scale: i8,
    },
}

impl RuntimeInFilterValues {
    fn new(data_type: &DataType) -> Result<Self, crate::runtime::task::ExecutionFailure> {
        match data_type {
            DataType::Int8 => Ok(Self::Int8(HashSet::new())),
            DataType::Int16 => Ok(Self::Int16(HashSet::new())),
            DataType::Int32 => Ok(Self::Int32(HashSet::new())),
            DataType::Int64 => Ok(Self::Int64(HashSet::new())),
            DataType::FixedSizeBinary(width) if *width == largeint::LARGEINT_BYTE_WIDTH => {
                Ok(Self::LargeInt(HashSet::new()))
            }
            DataType::Float32 => Ok(Self::Float32(HashSet::new())),
            DataType::Float64 => Ok(Self::Float64(HashSet::new())),
            DataType::Boolean => Ok(Self::Bool(HashSet::new())),
            DataType::Utf8 => Ok(Self::Utf8(HashSet::new())),
            DataType::Date32 => Ok(Self::Date32(HashSet::new())),
            DataType::Timestamp(arrow::datatypes::TimeUnit::Second, _) => {
                Ok(Self::TimestampSecond(HashSet::new()))
            }
            DataType::Timestamp(arrow::datatypes::TimeUnit::Millisecond, _) => {
                Ok(Self::TimestampMillisecond(HashSet::new()))
            }
            DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, _) => {
                Ok(Self::TimestampMicrosecond(HashSet::new()))
            }
            DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, _) => {
                Ok(Self::TimestampNanosecond(HashSet::new()))
            }
            DataType::Decimal128(precision, scale) => Ok(Self::Decimal128 {
                values: HashSet::new(),
                precision: *precision,
                scale: *scale,
            }),
            other => Err(crate::exec::runtime_filter::failure::contract(
                format_args!("unsupported runtime in-filter type: {:?}", other),
            )),
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            RuntimeInFilterValues::Int8(values) => values.is_empty(),
            RuntimeInFilterValues::Int16(values) => values.is_empty(),
            RuntimeInFilterValues::Int32(values) => values.is_empty(),
            RuntimeInFilterValues::Int64(values) => values.is_empty(),
            RuntimeInFilterValues::LargeInt(values) => values.is_empty(),
            RuntimeInFilterValues::Float32(values) => values.is_empty(),
            RuntimeInFilterValues::Float64(values) => values.is_empty(),
            RuntimeInFilterValues::Bool(values) => values.is_empty(),
            RuntimeInFilterValues::Utf8(values) => values.is_empty(),
            RuntimeInFilterValues::Date32(values) => values.is_empty(),
            RuntimeInFilterValues::TimestampSecond(values) => values.is_empty(),
            RuntimeInFilterValues::TimestampMillisecond(values) => values.is_empty(),
            RuntimeInFilterValues::TimestampMicrosecond(values) => values.is_empty(),
            RuntimeInFilterValues::TimestampNanosecond(values) => values.is_empty(),
            RuntimeInFilterValues::Decimal128 { values, .. } => values.is_empty(),
        }
    }

    fn empty_like(&self) -> Self {
        match self {
            RuntimeInFilterValues::Int8(_) => RuntimeInFilterValues::Int8(HashSet::new()),
            RuntimeInFilterValues::Int16(_) => RuntimeInFilterValues::Int16(HashSet::new()),
            RuntimeInFilterValues::Int32(_) => RuntimeInFilterValues::Int32(HashSet::new()),
            RuntimeInFilterValues::Int64(_) => RuntimeInFilterValues::Int64(HashSet::new()),
            RuntimeInFilterValues::LargeInt(_) => RuntimeInFilterValues::LargeInt(HashSet::new()),
            RuntimeInFilterValues::Float32(_) => RuntimeInFilterValues::Float32(HashSet::new()),
            RuntimeInFilterValues::Float64(_) => RuntimeInFilterValues::Float64(HashSet::new()),
            RuntimeInFilterValues::Bool(_) => RuntimeInFilterValues::Bool(HashSet::new()),
            RuntimeInFilterValues::Utf8(_) => RuntimeInFilterValues::Utf8(HashSet::new()),
            RuntimeInFilterValues::Date32(_) => RuntimeInFilterValues::Date32(HashSet::new()),
            RuntimeInFilterValues::TimestampSecond(_) => {
                RuntimeInFilterValues::TimestampSecond(HashSet::new())
            }
            RuntimeInFilterValues::TimestampMillisecond(_) => {
                RuntimeInFilterValues::TimestampMillisecond(HashSet::new())
            }
            RuntimeInFilterValues::TimestampMicrosecond(_) => {
                RuntimeInFilterValues::TimestampMicrosecond(HashSet::new())
            }
            RuntimeInFilterValues::TimestampNanosecond(_) => {
                RuntimeInFilterValues::TimestampNanosecond(HashSet::new())
            }
            RuntimeInFilterValues::Decimal128 {
                precision, scale, ..
            } => RuntimeInFilterValues::Decimal128 {
                values: HashSet::new(),
                precision: *precision,
                scale: *scale,
            },
        }
    }

    fn insert_array(
        &mut self,
        array: &ArrayRef,
    ) -> Result<(), crate::runtime::task::ExecutionFailure> {
        match self {
            RuntimeInFilterValues::Int8(values) => {
                let arr = array.as_any().downcast_ref::<Int8Array>().ok_or_else(|| {
                    crate::exec::runtime_filter::failure::contract(
                        "runtime in-filter type mismatch for Int8",
                    )
                })?;
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        continue;
                    }
                    values.insert(arr.value(i));
                }
                Ok(())
            }
            RuntimeInFilterValues::Int16(values) => {
                let arr = array.as_any().downcast_ref::<Int16Array>().ok_or_else(|| {
                    crate::exec::runtime_filter::failure::contract(
                        "runtime in-filter type mismatch for Int16",
                    )
                })?;
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        continue;
                    }
                    values.insert(arr.value(i));
                }
                Ok(())
            }
            RuntimeInFilterValues::Int32(values) => {
                let arr = array.as_any().downcast_ref::<Int32Array>().ok_or_else(|| {
                    crate::exec::runtime_filter::failure::contract(
                        "runtime in-filter type mismatch for Int32",
                    )
                })?;
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        continue;
                    }
                    values.insert(arr.value(i));
                }
                Ok(())
            }
            RuntimeInFilterValues::Int64(values) => {
                let arr = array.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
                    crate::exec::runtime_filter::failure::contract(
                        "runtime in-filter type mismatch for Int64",
                    )
                })?;
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        continue;
                    }
                    values.insert(arr.value(i));
                }
                Ok(())
            }
            RuntimeInFilterValues::LargeInt(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<FixedSizeBinaryArray>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for LargeInt",
                        )
                    })?;
                if arr.value_length() != largeint::LARGEINT_BYTE_WIDTH {
                    return Err(crate::exec::runtime_filter::failure::contract(
                        "runtime in-filter type mismatch for LargeInt",
                    ));
                }
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        continue;
                    }
                    values.insert(largeint::i128_from_be_bytes(arr.value(i))?);
                }
                Ok(())
            }
            RuntimeInFilterValues::Float32(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for Float32",
                        )
                    })?;
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        continue;
                    }
                    values.insert(arr.value(i).to_bits());
                }
                Ok(())
            }
            RuntimeInFilterValues::Float64(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for Float64",
                        )
                    })?;
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        continue;
                    }
                    values.insert(arr.value(i).to_bits());
                }
                Ok(())
            }
            RuntimeInFilterValues::Bool(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for Boolean",
                        )
                    })?;
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        continue;
                    }
                    values.insert(arr.value(i));
                }
                Ok(())
            }
            RuntimeInFilterValues::Utf8(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for Utf8",
                        )
                    })?;
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        continue;
                    }
                    values.insert(arr.value(i).to_string());
                }
                Ok(())
            }
            RuntimeInFilterValues::Date32(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for Date32",
                        )
                    })?;
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        continue;
                    }
                    values.insert(arr.value(i));
                }
                Ok(())
            }
            RuntimeInFilterValues::TimestampSecond(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for TimestampSecond",
                        )
                    })?;
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        continue;
                    }
                    values.insert(arr.value(i));
                }
                Ok(())
            }
            RuntimeInFilterValues::TimestampMillisecond(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for TimestampMillisecond",
                        )
                    })?;
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        continue;
                    }
                    values.insert(arr.value(i));
                }
                Ok(())
            }
            RuntimeInFilterValues::TimestampMicrosecond(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for TimestampMicrosecond",
                        )
                    })?;
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        continue;
                    }
                    values.insert(arr.value(i));
                }
                Ok(())
            }
            RuntimeInFilterValues::TimestampNanosecond(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for TimestampNanosecond",
                        )
                    })?;
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        continue;
                    }
                    values.insert(arr.value(i));
                }
                Ok(())
            }
            RuntimeInFilterValues::Decimal128 {
                values,
                precision,
                scale,
            } => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for Decimal128",
                        )
                    })?;
                let DataType::Decimal128(arr_precision, arr_scale) = arr.data_type() else {
                    return Err(crate::exec::runtime_filter::failure::contract(
                        "runtime in-filter type mismatch for Decimal128",
                    ));
                };
                if *arr_precision != *precision || *arr_scale != *scale {
                    return Err(crate::exec::runtime_filter::failure::contract(
                        "runtime in-filter decimal type mismatch",
                    ));
                }
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        continue;
                    }
                    values.insert(arr.value(i));
                }
                Ok(())
            }
        }
    }

    fn contains(
        &self,
        array: &ArrayRef,
        row: usize,
    ) -> Result<bool, crate::runtime::task::ExecutionFailure> {
        match self {
            RuntimeInFilterValues::Int8(values) => {
                let arr = array.as_any().downcast_ref::<Int8Array>().ok_or_else(|| {
                    crate::exec::runtime_filter::failure::contract(
                        "runtime in-filter type mismatch for Int8",
                    )
                })?;
                Ok(values.contains(&arr.value(row)))
            }
            RuntimeInFilterValues::Int16(values) => {
                let arr = array.as_any().downcast_ref::<Int16Array>().ok_or_else(|| {
                    crate::exec::runtime_filter::failure::contract(
                        "runtime in-filter type mismatch for Int16",
                    )
                })?;
                Ok(values.contains(&arr.value(row)))
            }
            RuntimeInFilterValues::Int32(values) => {
                let arr = array.as_any().downcast_ref::<Int32Array>().ok_or_else(|| {
                    crate::exec::runtime_filter::failure::contract(
                        "runtime in-filter type mismatch for Int32",
                    )
                })?;
                Ok(values.contains(&arr.value(row)))
            }
            RuntimeInFilterValues::Int64(values) => {
                let arr = array.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
                    crate::exec::runtime_filter::failure::contract(
                        "runtime in-filter type mismatch for Int64",
                    )
                })?;
                Ok(values.contains(&arr.value(row)))
            }
            RuntimeInFilterValues::LargeInt(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<FixedSizeBinaryArray>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for LargeInt",
                        )
                    })?;
                if arr.value_length() != largeint::LARGEINT_BYTE_WIDTH {
                    return Err(crate::exec::runtime_filter::failure::contract(
                        "runtime in-filter type mismatch for LargeInt",
                    ));
                }
                let value = largeint::i128_from_be_bytes(arr.value(row))?;
                Ok(values.contains(&value))
            }
            RuntimeInFilterValues::Float32(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for Float32",
                        )
                    })?;
                Ok(values.contains(&arr.value(row).to_bits()))
            }
            RuntimeInFilterValues::Float64(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for Float64",
                        )
                    })?;
                Ok(values.contains(&arr.value(row).to_bits()))
            }
            RuntimeInFilterValues::Bool(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for Boolean",
                        )
                    })?;
                Ok(values.contains(&arr.value(row)))
            }
            RuntimeInFilterValues::Utf8(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for Utf8",
                        )
                    })?;
                Ok(values.contains(arr.value(row)))
            }
            RuntimeInFilterValues::Date32(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Date32Array>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for Date32",
                        )
                    })?;
                Ok(values.contains(&arr.value(row)))
            }
            RuntimeInFilterValues::TimestampSecond(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<TimestampSecondArray>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for TimestampSecond",
                        )
                    })?;
                Ok(values.contains(&arr.value(row)))
            }
            RuntimeInFilterValues::TimestampMillisecond(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for TimestampMillisecond",
                        )
                    })?;
                Ok(values.contains(&arr.value(row)))
            }
            RuntimeInFilterValues::TimestampMicrosecond(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for TimestampMicrosecond",
                        )
                    })?;
                Ok(values.contains(&arr.value(row)))
            }
            RuntimeInFilterValues::TimestampNanosecond(values) => {
                let arr = array
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for TimestampNanosecond",
                        )
                    })?;
                Ok(values.contains(&arr.value(row)))
            }
            RuntimeInFilterValues::Decimal128 {
                values,
                precision,
                scale,
            } => {
                let arr = array
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                    .ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter type mismatch for Decimal128",
                        )
                    })?;
                let DataType::Decimal128(arr_precision, arr_scale) = arr.data_type() else {
                    return Err(crate::exec::runtime_filter::failure::contract(
                        "runtime in-filter type mismatch for Decimal128",
                    ));
                };
                if *arr_precision != *precision || *arr_scale != *scale {
                    return Err(crate::exec::runtime_filter::failure::contract(
                        "runtime in-filter decimal type mismatch",
                    ));
                }
                Ok(values.contains(&arr.value(row)))
            }
        }
    }

    fn merge_from(
        &mut self,
        other: &RuntimeInFilterValues,
    ) -> Result<(), crate::runtime::task::ExecutionFailure> {
        match (self, other) {
            (RuntimeInFilterValues::Int8(lhs), RuntimeInFilterValues::Int8(rhs)) => {
                lhs.extend(rhs.iter().copied());
                Ok(())
            }
            (RuntimeInFilterValues::Int16(lhs), RuntimeInFilterValues::Int16(rhs)) => {
                lhs.extend(rhs.iter().copied());
                Ok(())
            }
            (RuntimeInFilterValues::Int32(lhs), RuntimeInFilterValues::Int32(rhs)) => {
                lhs.extend(rhs.iter().copied());
                Ok(())
            }
            (RuntimeInFilterValues::Int64(lhs), RuntimeInFilterValues::Int64(rhs)) => {
                lhs.extend(rhs.iter().copied());
                Ok(())
            }
            (RuntimeInFilterValues::LargeInt(lhs), RuntimeInFilterValues::LargeInt(rhs)) => {
                lhs.extend(rhs.iter().copied());
                Ok(())
            }
            (RuntimeInFilterValues::Float32(lhs), RuntimeInFilterValues::Float32(rhs)) => {
                lhs.extend(rhs.iter().copied());
                Ok(())
            }
            (RuntimeInFilterValues::Float64(lhs), RuntimeInFilterValues::Float64(rhs)) => {
                lhs.extend(rhs.iter().copied());
                Ok(())
            }
            (RuntimeInFilterValues::Bool(lhs), RuntimeInFilterValues::Bool(rhs)) => {
                lhs.extend(rhs.iter().copied());
                Ok(())
            }
            (RuntimeInFilterValues::Utf8(lhs), RuntimeInFilterValues::Utf8(rhs)) => {
                lhs.extend(rhs.iter().cloned());
                Ok(())
            }
            (RuntimeInFilterValues::Date32(lhs), RuntimeInFilterValues::Date32(rhs)) => {
                lhs.extend(rhs.iter().copied());
                Ok(())
            }
            (
                RuntimeInFilterValues::TimestampSecond(lhs),
                RuntimeInFilterValues::TimestampSecond(rhs),
            ) => {
                lhs.extend(rhs.iter().copied());
                Ok(())
            }
            (
                RuntimeInFilterValues::TimestampMillisecond(lhs),
                RuntimeInFilterValues::TimestampMillisecond(rhs),
            ) => {
                lhs.extend(rhs.iter().copied());
                Ok(())
            }
            (
                RuntimeInFilterValues::TimestampMicrosecond(lhs),
                RuntimeInFilterValues::TimestampMicrosecond(rhs),
            ) => {
                lhs.extend(rhs.iter().copied());
                Ok(())
            }
            (
                RuntimeInFilterValues::TimestampNanosecond(lhs),
                RuntimeInFilterValues::TimestampNanosecond(rhs),
            ) => {
                lhs.extend(rhs.iter().copied());
                Ok(())
            }
            (
                RuntimeInFilterValues::Decimal128 {
                    values: lhs,
                    precision: lp,
                    scale: ls,
                },
                RuntimeInFilterValues::Decimal128 {
                    values: rhs,
                    precision: rp,
                    scale: rs,
                },
            ) => {
                if lp != rp || ls != rs {
                    return Err(crate::exec::runtime_filter::failure::contract(
                        "runtime in-filter decimal type mismatch",
                    ));
                }
                lhs.extend(rhs.iter().copied());
                Ok(())
            }
            _ => Err(crate::exec::runtime_filter::failure::contract(
                "runtime in-filter type mismatch",
            )),
        }
    }

    fn min_max_predicate_values(
        &self,
    ) -> Result<
        Option<(MinMaxPredicateValue, MinMaxPredicateValue)>,
        crate::runtime::task::ExecutionFailure,
    > {
        match self {
            RuntimeInFilterValues::Int8(values) => Ok(min_max_i32(
                values.iter().map(|v| i32::from(*v)),
            )
            .map(|(min, max)| {
                (
                    MinMaxPredicateValue::Int32(min),
                    MinMaxPredicateValue::Int32(max),
                )
            })),
            RuntimeInFilterValues::Int16(values) => Ok(min_max_i32(
                values.iter().map(|v| i32::from(*v)),
            )
            .map(|(min, max)| {
                (
                    MinMaxPredicateValue::Int32(min),
                    MinMaxPredicateValue::Int32(max),
                )
            })),
            RuntimeInFilterValues::Int32(values) => {
                Ok(min_max_i32(values.iter().copied()).map(|(min, max)| {
                    (
                        MinMaxPredicateValue::Int32(min),
                        MinMaxPredicateValue::Int32(max),
                    )
                }))
            }
            RuntimeInFilterValues::Int64(values) => {
                Ok(min_max_i64(values.iter().copied()).map(|(min, max)| {
                    (
                        MinMaxPredicateValue::Int64(min),
                        MinMaxPredicateValue::Int64(max),
                    )
                }))
            }
            RuntimeInFilterValues::LargeInt(values) => Ok(min_max_i128(values.iter().copied())
                .map(|(min, max)| {
                    (
                        MinMaxPredicateValue::LargeInt(min),
                        MinMaxPredicateValue::LargeInt(max),
                    )
                })),
            RuntimeInFilterValues::Date32(values) => {
                Ok(min_max_i32(values.iter().copied()).map(|(min, max)| {
                    (
                        MinMaxPredicateValue::Date32(min),
                        MinMaxPredicateValue::Date32(max),
                    )
                }))
            }
            RuntimeInFilterValues::TimestampSecond(values)
            | RuntimeInFilterValues::TimestampMillisecond(values)
            | RuntimeInFilterValues::TimestampMicrosecond(values) => {
                let map_unit = |v: &i64| -> Result<i64, crate::runtime::task::ExecutionFailure> {
                    timestamp_to_microseconds(*v, self.timestamp_unit()).ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter timestamp conversion overflow",
                        )
                    })
                };
                let mut converted = Vec::with_capacity(values.len());
                for v in values {
                    converted.push(map_unit(v)?);
                }
                Ok(min_max_i64(converted).map(|(min, max)| {
                    (
                        MinMaxPredicateValue::DateTimeMicros(min),
                        MinMaxPredicateValue::DateTimeMicros(max),
                    )
                }))
            }
            RuntimeInFilterValues::TimestampNanosecond(values) => {
                Ok(min_max_i64(values.iter().copied()).map(|(min, max)| {
                    (
                        MinMaxPredicateValue::DateTimeNanos(min),
                        MinMaxPredicateValue::DateTimeNanos(max),
                    )
                }))
            }
            RuntimeInFilterValues::Float32(values) => Ok(min_max_f32(
                values.iter().map(|v| f32::from_bits(*v)),
            )
            .map(|(min, max)| {
                (
                    MinMaxPredicateValue::Float(min),
                    MinMaxPredicateValue::Float(max),
                )
            })),
            RuntimeInFilterValues::Float64(values) => Ok(min_max_f64(
                values.iter().map(|v| f64::from_bits(*v)),
            )
            .map(|(min, max)| {
                (
                    MinMaxPredicateValue::Double(min),
                    MinMaxPredicateValue::Double(max),
                )
            })),
            RuntimeInFilterValues::Bool(values) => {
                Ok(min_max_bool(values.iter().copied()).map(|(min, max)| {
                    (
                        MinMaxPredicateValue::Boolean(min),
                        MinMaxPredicateValue::Boolean(max),
                    )
                }))
            }
            RuntimeInFilterValues::Utf8(values) => Ok(min_max_bytes(
                values.iter().map(|v| v.as_bytes()),
            )
            .map(|(min, max)| {
                (
                    MinMaxPredicateValue::ByteArray(min),
                    MinMaxPredicateValue::ByteArray(max),
                )
            })),
            RuntimeInFilterValues::Decimal128 {
                values,
                precision,
                scale,
            } => Ok(min_max_i128(values.iter().copied()).map(|(min, max)| {
                (
                    MinMaxPredicateValue::Decimal128 {
                        value: min,
                        precision: *precision,
                        scale: *scale,
                    },
                    MinMaxPredicateValue::Decimal128 {
                        value: max,
                        precision: *precision,
                        scale: *scale,
                    },
                )
            })),
        }
    }

    fn scan_predicate_values(
        &self,
        max_values: usize,
    ) -> Result<Option<Vec<MinMaxPredicateValue>>, crate::runtime::task::ExecutionFailure> {
        if max_values == 0 {
            return Ok(None);
        }
        match self {
            RuntimeInFilterValues::Int8(values) => bounded_values(values, max_values, |value| {
                MinMaxPredicateValue::Int32(i32::from(*value))
            }),
            RuntimeInFilterValues::Int16(values) => bounded_values(values, max_values, |value| {
                MinMaxPredicateValue::Int32(i32::from(*value))
            }),
            RuntimeInFilterValues::Int32(values) => bounded_values(values, max_values, |value| {
                MinMaxPredicateValue::Int32(*value)
            }),
            RuntimeInFilterValues::Int64(values) => bounded_values(values, max_values, |value| {
                MinMaxPredicateValue::Int64(*value)
            }),
            RuntimeInFilterValues::LargeInt(values) => {
                bounded_values(values, max_values, |value| {
                    MinMaxPredicateValue::LargeInt(*value)
                })
            }
            RuntimeInFilterValues::Bool(values) => bounded_values(values, max_values, |value| {
                MinMaxPredicateValue::Boolean(*value)
            }),
            RuntimeInFilterValues::Utf8(values) => bounded_values(values, max_values, |value| {
                MinMaxPredicateValue::ByteArray(value.as_bytes().to_vec())
            }),
            RuntimeInFilterValues::Date32(values) => bounded_values(values, max_values, |value| {
                MinMaxPredicateValue::Date32(*value)
            }),
            RuntimeInFilterValues::TimestampSecond(values)
            | RuntimeInFilterValues::TimestampMillisecond(values)
            | RuntimeInFilterValues::TimestampMicrosecond(values) => {
                if values.is_empty() || values.len() > max_values {
                    return Ok(None);
                }
                let unit = self.timestamp_unit();
                let mut converted = Vec::with_capacity(values.len());
                for value in values {
                    let micros = timestamp_to_microseconds(*value, unit).ok_or_else(|| {
                        crate::exec::runtime_filter::failure::contract(
                            "runtime in-filter timestamp conversion overflow",
                        )
                    })?;
                    converted.push(MinMaxPredicateValue::DateTimeMicros(micros));
                }
                Ok(Some(converted))
            }
            RuntimeInFilterValues::TimestampNanosecond(values) => {
                bounded_values(values, max_values, |value| {
                    MinMaxPredicateValue::DateTimeNanos(*value)
                })
            }
            RuntimeInFilterValues::Decimal128 {
                values,
                precision,
                scale,
            } => bounded_values(values, max_values, |value| {
                MinMaxPredicateValue::Decimal128 {
                    value: *value,
                    precision: *precision,
                    scale: *scale,
                }
            }),
            RuntimeInFilterValues::Float32(_) | RuntimeInFilterValues::Float64(_) => Ok(None),
        }
    }

    fn timestamp_unit(&self) -> arrow::datatypes::TimeUnit {
        match self {
            RuntimeInFilterValues::TimestampSecond(_) => arrow::datatypes::TimeUnit::Second,
            RuntimeInFilterValues::TimestampMillisecond(_) => {
                arrow::datatypes::TimeUnit::Millisecond
            }
            RuntimeInFilterValues::TimestampMicrosecond(_) => {
                arrow::datatypes::TimeUnit::Microsecond
            }
            RuntimeInFilterValues::TimestampNanosecond(_) => arrow::datatypes::TimeUnit::Nanosecond,
            _ => arrow::datatypes::TimeUnit::Microsecond,
        }
    }
}

fn bounded_values<T, F>(
    values: &HashSet<T>,
    max_values: usize,
    convert: F,
) -> Result<Option<Vec<MinMaxPredicateValue>>, crate::runtime::task::ExecutionFailure>
where
    T: Eq + std::hash::Hash,
    F: Fn(&T) -> MinMaxPredicateValue,
{
    if values.is_empty() || values.len() > max_values {
        return Ok(None);
    }
    let converted = values.iter().map(convert).collect::<Vec<_>>();
    Ok(Some(converted))
}

fn timestamp_to_microseconds(value: i64, unit: arrow::datatypes::TimeUnit) -> Option<i64> {
    match unit {
        arrow::datatypes::TimeUnit::Second => value.checked_mul(1_000_000),
        arrow::datatypes::TimeUnit::Millisecond => value.checked_mul(1_000),
        arrow::datatypes::TimeUnit::Microsecond => Some(value),
        arrow::datatypes::TimeUnit::Nanosecond => Some(value / 1_000),
    }
}

fn min_max_i32<I>(iter: I) -> Option<(i32, i32)>
where
    I: IntoIterator<Item = i32>,
{
    let mut it = iter.into_iter();
    let first = it.next()?;
    let mut min = first;
    let mut max = first;
    for v in it {
        if v < min {
            min = v;
        }
        if v > max {
            max = v;
        }
    }
    Some((min, max))
}

fn min_max_i64<I>(iter: I) -> Option<(i64, i64)>
where
    I: IntoIterator<Item = i64>,
{
    let mut it = iter.into_iter();
    let first = it.next()?;
    let mut min = first;
    let mut max = first;
    for v in it {
        if v < min {
            min = v;
        }
        if v > max {
            max = v;
        }
    }
    Some((min, max))
}

fn min_max_i128<I>(iter: I) -> Option<(i128, i128)>
where
    I: IntoIterator<Item = i128>,
{
    let mut it = iter.into_iter();
    let first = it.next()?;
    let mut min = first;
    let mut max = first;
    for v in it {
        if v < min {
            min = v;
        }
        if v > max {
            max = v;
        }
    }
    Some((min, max))
}

fn min_max_f64<I>(iter: I) -> Option<(f64, f64)>
where
    I: IntoIterator<Item = f64>,
{
    let mut min: Option<f64> = None;
    let mut max: Option<f64> = None;
    for v in iter {
        if v.is_nan() {
            continue;
        }
        min = Some(match min {
            Some(cur) => cur.min(v),
            None => v,
        });
        max = Some(match max {
            Some(cur) => cur.max(v),
            None => v,
        });
    }
    match (min, max) {
        (Some(min), Some(max)) => Some((min, max)),
        _ => None,
    }
}

fn min_max_f32<I>(iter: I) -> Option<(f32, f32)>
where
    I: IntoIterator<Item = f32>,
{
    let mut min: Option<f32> = None;
    let mut max: Option<f32> = None;
    for v in iter {
        if v.is_nan() {
            continue;
        }
        min = Some(match min {
            Some(cur) => cur.min(v),
            None => v,
        });
        max = Some(match max {
            Some(cur) => cur.max(v),
            None => v,
        });
    }
    match (min, max) {
        (Some(min), Some(max)) => Some((min, max)),
        _ => None,
    }
}

fn min_max_bool<I>(iter: I) -> Option<(bool, bool)>
where
    I: IntoIterator<Item = bool>,
{
    let mut it = iter.into_iter();
    let first = it.next()?;
    let mut min = first;
    let mut max = first;
    for v in it {
        if !v {
            min = false;
        }
        if v {
            max = true;
        }
    }
    Some((min, max))
}

fn min_max_bytes<'a, I>(iter: I) -> Option<(Vec<u8>, Vec<u8>)>
where
    I: IntoIterator<Item = &'a [u8]>,
{
    let mut it = iter.into_iter();
    let first = it.next()?;
    let mut min = first;
    let mut max = first;
    for v in it {
        if v < min {
            min = v;
        }
        if v > max {
            max = v;
        }
    }
    Some((min.to_vec(), max.to_vec()))
}

#[allow(
    dead_code,
    reason = "In-filter codec helpers are retained for runtime-filter compatibility."
)]
impl RuntimeInFilter {
    pub(in crate::exec::runtime_filter) fn new(
        filter_id: i32,
        slot_id: SlotId,
        values: RuntimeInFilterValues,
    ) -> Self {
        Self {
            filter_id,
            slot_id,
            values,
        }
    }

    pub fn empty(
        filter_id: i32,
        slot_id: SlotId,
        data_type: &DataType,
    ) -> Result<Self, crate::runtime::task::ExecutionFailure> {
        let values = RuntimeInFilterValues::new(data_type)?;
        Ok(Self {
            filter_id,
            slot_id,
            values,
        })
    }

    pub fn filter_id(&self) -> i32 {
        self.filter_id
    }

    pub fn slot_id(&self) -> SlotId {
        self.slot_id
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn min_max_predicate_values(
        &self,
    ) -> Result<
        Option<(MinMaxPredicateValue, MinMaxPredicateValue)>,
        crate::runtime::task::ExecutionFailure,
    > {
        self.values.min_max_predicate_values()
    }

    pub fn scan_predicate_values(
        &self,
        max_values: usize,
    ) -> Result<Option<Vec<MinMaxPredicateValue>>, crate::runtime::task::ExecutionFailure> {
        self.values.scan_predicate_values(max_values)
    }

    pub(in crate::exec::runtime_filter) fn values(&self) -> &RuntimeInFilterValues {
        &self.values
    }

    pub(in crate::exec::runtime_filter) fn contains(
        &self,
        array: &ArrayRef,
        row: usize,
    ) -> Result<bool, crate::runtime::task::ExecutionFailure> {
        self.values.contains(array, row)
    }
}

impl RuntimeInFilter {
    /// Constructs an in-filter for owner-local tests and test adapters.
    pub fn new_for_test(
        filter_id: i32,
        slot_id: novarocks_local_program::SlotId,
        data_type: &arrow::datatypes::DataType,
    ) -> Result<Self, crate::runtime::task::ExecutionFailure> {
        Ok(Self {
            filter_id,
            slot_id,
            values: RuntimeInFilterValues::new(data_type)?,
        })
    }

    pub fn insert_array_for_test(
        &mut self,
        array: &arrow::array::ArrayRef,
    ) -> Result<(), crate::runtime::task::ExecutionFailure> {
        self.values.insert_array(array)
    }
}

impl RuntimeInFilter {
    pub fn merge_from(
        &mut self,
        other: &RuntimeInFilter,
    ) -> Result<(), crate::runtime::task::ExecutionFailure> {
        if self.filter_id != other.filter_id || self.slot_id != other.slot_id {
            return Err(crate::exec::runtime_filter::failure::contract(
                "runtime in-filter metadata mismatch",
            ));
        }
        self.values.merge_from(&other.values)
    }

    pub fn with_slot_id(&self, slot_id: SlotId) -> Self {
        if self.slot_id == slot_id {
            return self.clone();
        }
        Self {
            filter_id: self.filter_id,
            slot_id,
            values: self.values.clone(),
        }
    }

    pub fn empty_like(&self) -> Self {
        Self {
            filter_id: self.filter_id,
            slot_id: self.slot_id,
            values: self.values.empty_like(),
        }
    }

    pub fn filter_chunk_with_array(
        &self,
        array: &ArrayRef,
        chunk: Chunk,
    ) -> Result<Option<Chunk>, crate::runtime::task::ExecutionFailure> {
        if self.is_empty() {
            return Ok(Some(chunk));
        }
        if chunk.is_empty() {
            return Ok(Some(chunk));
        }
        if array.len() != chunk.len() {
            return Err(crate::exec::runtime_filter::failure::contract(
                "runtime in-filter array length mismatch",
            ));
        }
        let len = chunk.len();
        let mut keep = vec![true; len];
        for (row, keep_row) in keep.iter_mut().enumerate().take(len) {
            if !*keep_row {
                continue;
            }
            if array.is_null(row) {
                *keep_row = false;
                continue;
            }
            if !self.values.contains(array, row)? {
                *keep_row = false;
            }
        }
        if keep.iter().all(|v| *v) {
            return Ok(Some(chunk));
        }
        if keep.iter().all(|v| !*v) {
            return Ok(None);
        }
        let mask = BooleanArray::from(keep);
        let filtered_batch =
            filter_record_batch(chunk.record_batch(), &mask).map_err(|source| {
                crate::exec::runtime_filter::failure::arrow("filter batch", source)
            })?;
        Ok(Some(Chunk::new_like(filtered_batch, &chunk)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::min_max_predicate::MinMaxPredicateValue;
    use novarocks_local_program::SlotId;

    #[test]
    fn runtime_in_filter_discrete_values_are_bounded() {
        let filter = RuntimeInFilter::new(
            7,
            SlotId::new(3),
            RuntimeInFilterValues::Int32([10, 1, 5].into_iter().collect()),
        );

        let values = filter
            .scan_predicate_values(8)
            .expect("scan predicate values")
            .expect("bounded set");

        assert_eq!(values.len(), 3);
        assert!(values.contains(&MinMaxPredicateValue::Int32(1)));
        assert!(values.contains(&MinMaxPredicateValue::Int32(5)));
        assert!(values.contains(&MinMaxPredicateValue::Int32(10)));
    }

    #[test]
    fn runtime_in_filter_discrete_values_fall_back_when_too_large() {
        let filter = RuntimeInFilter::new(
            7,
            SlotId::new(3),
            RuntimeInFilterValues::Int32((0..9).collect()),
        );

        assert!(
            filter
                .scan_predicate_values(8)
                .expect("scan predicate values")
                .is_none()
        );
    }

    #[test]
    fn runtime_in_filter_float_values_use_envelope_only() {
        let filter = RuntimeInFilter::new(
            7,
            SlotId::new(3),
            RuntimeInFilterValues::Float32(
                [1.0f32.to_bits(), 2.0f32.to_bits()].into_iter().collect(),
            ),
        );

        assert!(
            filter
                .scan_predicate_values(8)
                .expect("scan predicate values")
                .is_none()
        );
    }

    #[test]
    fn runtime_in_filter_timestamp_ns_discrete_values_keep_nanoseconds() {
        let filter = RuntimeInFilter::new(
            7,
            SlotId::new(3),
            RuntimeInFilterValues::TimestampNanosecond([1_000_000_000i64].into_iter().collect()),
        );

        let values = filter
            .scan_predicate_values(8)
            .expect("scan predicate values")
            .expect("bounded set");

        assert_eq!(
            values,
            vec![MinMaxPredicateValue::DateTimeNanos(1_000_000_000)]
        );
    }

    #[test]
    fn runtime_in_filter_timestamp_ns_envelope_values_keep_nanoseconds() {
        let filter = RuntimeInFilter::new(
            7,
            SlotId::new(3),
            RuntimeInFilterValues::TimestampNanosecond(
                [2_000_000_000i64, 1_000_000_000i64].into_iter().collect(),
            ),
        );

        let values = filter
            .min_max_predicate_values()
            .expect("min/max predicate values")
            .expect("non-empty range");

        assert_eq!(
            values,
            (
                MinMaxPredicateValue::DateTimeNanos(1_000_000_000),
                MinMaxPredicateValue::DateTimeNanos(2_000_000_000)
            )
        );
    }
}
