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
//! Runtime min-max filter implementation.
//!
//! Responsibilities:
//! - Tracks typed lower/upper bounds and probes literals/rows against range constraints.
//! - Used for lightweight range pruning when bloom/IN filters are unavailable.
//!
//! Key exported interfaces:
//! - Types: `MinMaxValue`, `RuntimeMinMaxFilter`.
//!
//! Current limitations:
//! - Implements only the execution semantics currently wired by novarocks plan lowering and pipeline builder.
//! - Unsupported states should be surfaced as explicit runtime errors instead of fallback behavior.

use std::cmp::Ordering;

use arrow::array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use arrow::datatypes::{DataType, TimeUnit};

use crate::exec::min_max_predicate::{MinMaxPredicate, MinMaxPredicateValue};
use novarocks_functions::largeint;

use super::binary::{read_i8, read_i16_le, read_i32_le, read_i64_le, read_u8, read_u64_le};
use super::{RuntimeDecimalWidth, RuntimeFilterType};

#[derive(Clone, Debug)]
/// Typed bound values used by runtime min-max filters.
pub enum MinMaxValue {
    Bool(bool),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    LargeInt(i128),
    Float32(f32),
    Float64(f64),
    Date32(i32),
    Timestamp(i64),
    Utf8(String),
    Decimal128(i128),
}

impl MinMaxValue {
    fn cmp(&self, other: &MinMaxValue) -> Result<Ordering, crate::runtime::task::ExecutionFailure> {
        match (self, other) {
            (MinMaxValue::Bool(a), MinMaxValue::Bool(b)) => Ok(a.cmp(b)),
            (MinMaxValue::Int8(a), MinMaxValue::Int8(b)) => Ok(a.cmp(b)),
            (MinMaxValue::Int16(a), MinMaxValue::Int16(b)) => Ok(a.cmp(b)),
            (MinMaxValue::Int32(a), MinMaxValue::Int32(b)) => Ok(a.cmp(b)),
            (MinMaxValue::Int64(a), MinMaxValue::Int64(b)) => Ok(a.cmp(b)),
            (MinMaxValue::LargeInt(a), MinMaxValue::LargeInt(b)) => Ok(a.cmp(b)),
            (MinMaxValue::Float32(a), MinMaxValue::Float32(b)) => {
                a.partial_cmp(b).ok_or_else(|| {
                    crate::exec::runtime_filter::failure::contract(
                        "runtime min/max float32 compare failed",
                    )
                })
            }
            (MinMaxValue::Float64(a), MinMaxValue::Float64(b)) => {
                a.partial_cmp(b).ok_or_else(|| {
                    crate::exec::runtime_filter::failure::contract(
                        "runtime min/max float64 compare failed",
                    )
                })
            }
            (MinMaxValue::Date32(a), MinMaxValue::Date32(b)) => Ok(a.cmp(b)),
            (MinMaxValue::Timestamp(a), MinMaxValue::Timestamp(b)) => Ok(a.cmp(b)),
            (MinMaxValue::Utf8(a), MinMaxValue::Utf8(b)) => Ok(a.as_bytes().cmp(b.as_bytes())),
            (MinMaxValue::Decimal128(a), MinMaxValue::Decimal128(b)) => Ok(a.cmp(b)),
            _ => Err(crate::exec::runtime_filter::failure::contract(
                "runtime min/max value type mismatch",
            )),
        }
    }
}

#[derive(Clone, Debug)]
/// Runtime range filter that prunes rows using typed lower/upper bounds.
pub struct RuntimeMinMaxFilter {
    ltype: RuntimeFilterType,
    has_min_max: bool,
    min: MinMaxValue,
    max: MinMaxValue,
}

impl RuntimeMinMaxFilter {
    pub fn new(
        ltype: RuntimeFilterType,
        has_min_max: bool,
        min: MinMaxValue,
        max: MinMaxValue,
    ) -> Self {
        Self {
            ltype,
            has_min_max,
            min,
            max,
        }
    }

    #[allow(dead_code)]
    pub fn has_min_max(&self) -> bool {
        self.has_min_max
    }

    #[allow(dead_code)]
    pub fn min(&self) -> &MinMaxValue {
        &self.min
    }

    #[allow(dead_code)]
    pub fn max(&self) -> &MinMaxValue {
        &self.max
    }

    pub fn min_max_predicate_values(
        &self,
    ) -> Result<
        Option<(MinMaxPredicateValue, MinMaxPredicateValue)>,
        crate::runtime::task::ExecutionFailure,
    > {
        if !self.has_min_max {
            return Ok(None);
        }
        let to_value =
            |ltype: RuntimeFilterType,
             value: &MinMaxValue|
             -> Result<MinMaxPredicateValue, crate::runtime::task::ExecutionFailure> {
                match (ltype, value) {
                    (RuntimeFilterType::Boolean, MinMaxValue::Bool(v)) => {
                        Ok(MinMaxPredicateValue::Boolean(*v))
                    }
                    (RuntimeFilterType::Int8, MinMaxValue::Int8(v)) => {
                        Ok(MinMaxPredicateValue::Int32(i32::from(*v)))
                    }
                    (RuntimeFilterType::Int16, MinMaxValue::Int16(v)) => {
                        Ok(MinMaxPredicateValue::Int32(i32::from(*v)))
                    }
                    (RuntimeFilterType::Int32, MinMaxValue::Int32(v)) => {
                        Ok(MinMaxPredicateValue::Int32(*v))
                    }
                    (RuntimeFilterType::Int64, MinMaxValue::Int64(v)) => {
                        Ok(MinMaxPredicateValue::Int64(*v))
                    }
                    (RuntimeFilterType::LargeInt, MinMaxValue::LargeInt(v)) => {
                        Ok(MinMaxPredicateValue::LargeInt(*v))
                    }
                    (RuntimeFilterType::Float32, MinMaxValue::Float32(v)) => {
                        Ok(MinMaxPredicateValue::Float(*v))
                    }
                    (RuntimeFilterType::Float64, MinMaxValue::Float64(v)) => {
                        Ok(MinMaxPredicateValue::Double(*v))
                    }
                    (RuntimeFilterType::Date32, MinMaxValue::Date32(v)) => {
                        Ok(MinMaxPredicateValue::Date32(*v))
                    }
                    (RuntimeFilterType::TimestampMicros, MinMaxValue::Timestamp(v))
                    | (RuntimeFilterType::TimeMicros, MinMaxValue::Timestamp(v)) => {
                        Ok(MinMaxPredicateValue::DateTimeMicros(*v))
                    }
                    (t, MinMaxValue::Utf8(v)) if is_utf8_type(&t) => {
                        Ok(MinMaxPredicateValue::ByteArray(v.as_bytes().to_vec()))
                    }
                    (
                        RuntimeFilterType::Decimal {
                            precision: Some(precision),
                            scale: Some(scale),
                            ..
                        },
                        MinMaxValue::Decimal128(value),
                    ) => Ok(MinMaxPredicateValue::Decimal128 {
                        value: *value,
                        precision,
                        scale,
                    }),
                    (t, MinMaxValue::Decimal128(_)) if is_decimal_type(&t) => Err(
                        crate::exec::runtime_filter::failure::contract(format_args!(
                            "runtime min/max conversion for decimal type {:?} is unsupported because precision/scale metadata is missing",
                            t
                        )),
                    ),
                    _ => Err(crate::exec::runtime_filter::failure::contract(
                        "runtime min/max predicate value type mismatch",
                    )),
                }
            };
        let min = to_value(self.ltype, &self.min)?;
        let max = to_value(self.ltype, &self.max)?;
        Ok(Some((min, max)))
    }

    pub fn full_range(
        ltype: RuntimeFilterType,
    ) -> Result<Self, crate::runtime::task::ExecutionFailure> {
        let (min, max) = full_range_values(&ltype)?;
        Ok(Self::new(ltype, true, min, max))
    }

    pub fn empty_range(
        ltype: RuntimeFilterType,
    ) -> Result<Self, crate::runtime::task::ExecutionFailure> {
        let (min, max) = empty_range_values(&ltype)?;
        Ok(Self::new(ltype, true, min, max))
    }

    pub fn from_arrays(
        ltype: RuntimeFilterType,
        arrays: &[ArrayRef],
    ) -> Result<Self, crate::runtime::task::ExecutionFailure> {
        if arrays.is_empty() {
            return Self::empty_range(ltype);
        }
        let mut min: Option<MinMaxValue> = None;
        let mut max: Option<MinMaxValue> = None;
        for array in arrays {
            match ltype {
                RuntimeFilterType::Boolean => {
                    let arr = as_array::<BooleanArray>(array, "Boolean")?;
                    for i in 0..arr.len() {
                        if arr.is_null(i) {
                            continue;
                        }
                        let value = MinMaxValue::Bool(arr.value(i));
                        update_min_max(value, &mut min, &mut max)?;
                    }
                }
                RuntimeFilterType::Int8 => {
                    let arr = as_array::<Int8Array>(array, "Int8")?;
                    for i in 0..arr.len() {
                        if arr.is_null(i) {
                            continue;
                        }
                        let value = MinMaxValue::Int8(arr.value(i));
                        update_min_max(value, &mut min, &mut max)?;
                    }
                }
                RuntimeFilterType::Int16 => {
                    let arr = as_array::<Int16Array>(array, "Int16")?;
                    for i in 0..arr.len() {
                        if arr.is_null(i) {
                            continue;
                        }
                        let value = MinMaxValue::Int16(arr.value(i));
                        update_min_max(value, &mut min, &mut max)?;
                    }
                }
                RuntimeFilterType::Int32 => {
                    let arr = as_array::<Int32Array>(array, "Int32")?;
                    for i in 0..arr.len() {
                        if arr.is_null(i) {
                            continue;
                        }
                        let value = MinMaxValue::Int32(arr.value(i));
                        update_min_max(value, &mut min, &mut max)?;
                    }
                }
                RuntimeFilterType::Int64 => {
                    let arr = as_array::<Int64Array>(array, "Int64")?;
                    for i in 0..arr.len() {
                        if arr.is_null(i) {
                            continue;
                        }
                        let value = MinMaxValue::Int64(arr.value(i));
                        update_min_max(value, &mut min, &mut max)?;
                    }
                }
                RuntimeFilterType::LargeInt => {
                    let arr = as_array::<FixedSizeBinaryArray>(array, "FixedSizeBinary(16)")?;
                    if arr.value_length() != largeint::LARGEINT_BYTE_WIDTH {
                        return Err(crate::exec::runtime_filter::failure::contract(
                            "runtime min/max type mismatch for FixedSizeBinary(16)",
                        ));
                    }
                    for i in 0..arr.len() {
                        if arr.is_null(i) {
                            continue;
                        }
                        let value =
                            MinMaxValue::LargeInt(largeint::i128_from_be_bytes(arr.value(i))?);
                        update_min_max(value, &mut min, &mut max)?;
                    }
                }
                RuntimeFilterType::Float32 => {
                    let arr = as_array::<Float32Array>(array, "Float32")?;
                    for i in 0..arr.len() {
                        if arr.is_null(i) {
                            continue;
                        }
                        let v = arr.value(i);
                        if v.is_nan() {
                            continue;
                        }
                        let value = MinMaxValue::Float32(v);
                        update_min_max(value, &mut min, &mut max)?;
                    }
                }
                RuntimeFilterType::Float64 => {
                    let arr = as_array::<Float64Array>(array, "Float64")?;
                    for i in 0..arr.len() {
                        if arr.is_null(i) {
                            continue;
                        }
                        let v = arr.value(i);
                        if v.is_nan() {
                            continue;
                        }
                        let value = MinMaxValue::Float64(v);
                        update_min_max(value, &mut min, &mut max)?;
                    }
                }
                RuntimeFilterType::Date32 => {
                    let arr = as_array::<Date32Array>(array, "Date32")?;
                    for i in 0..arr.len() {
                        if arr.is_null(i) {
                            continue;
                        }
                        let value = MinMaxValue::Date32(arr.value(i));
                        update_min_max(value, &mut min, &mut max)?;
                    }
                }
                t if t == RuntimeFilterType::TimestampMicros
                    || t == RuntimeFilterType::TimeMicros =>
                {
                    let (values, unit) = timestamp_values(array)?;
                    for (value, is_null) in values {
                        if is_null {
                            continue;
                        }
                        let value = MinMaxValue::Timestamp(to_microseconds(value, unit));
                        update_min_max(value, &mut min, &mut max)?;
                    }
                }
                t if is_utf8_type(&t) => {
                    let arr = as_array::<StringArray>(array, "Utf8")?;
                    for i in 0..arr.len() {
                        if arr.is_null(i) {
                            continue;
                        }
                        let value = MinMaxValue::Utf8(arr.value(i).to_string());
                        update_min_max(value, &mut min, &mut max)?;
                    }
                }
                t if is_decimal_type(&t) => {
                    let arr = as_array::<Decimal128Array>(array, "Decimal128")?;
                    for i in 0..arr.len() {
                        if arr.is_null(i) {
                            continue;
                        }
                        let value = MinMaxValue::Decimal128(arr.value(i));
                        update_min_max(value, &mut min, &mut max)?;
                    }
                }
                _ => {
                    return Err(crate::exec::runtime_filter::failure::contract(
                        format_args!("unsupported runtime min/max type: {:?}", ltype),
                    ));
                }
            }
        }
        let Some(min) = min else {
            return Self::empty_range(ltype);
        };
        let Some(max) = max else {
            return Self::empty_range(ltype);
        };
        Ok(Self::new(ltype, true, min, max))
    }

    /// Convenience wrapper that builds a `RuntimeMinMaxFilter` from a single array.
    ///
    /// Used by the AGG operator to construct a TopN filter from a group-by key column.
    pub fn from_array(
        ltype: RuntimeFilterType,
        array: &ArrayRef,
    ) -> Result<Self, crate::runtime::task::ExecutionFailure> {
        Self::from_arrays(ltype, std::slice::from_ref(array))
    }

    /// Build a ONE-SIDED min/max filter for a TopN runtime filter.
    /// For ASC (`is_asc == true`) only the upper bound is active (prune `col > max`);
    /// the lower bound is left at full-range so it never prunes the smallest keys.
    /// For DESC only the lower bound is active. Mirrors StarRocks
    /// `agg_runtime_filter_builder.cpp` (ASC tightens `_max`, DESC tightens `_min`).
    pub fn from_array_one_sided(
        ltype: RuntimeFilterType,
        array: &ArrayRef,
        is_asc: bool,
    ) -> Result<Self, crate::runtime::task::ExecutionFailure> {
        let data = Self::from_array(ltype, array)?;
        if !data.has_min_max {
            // No values (empty column) → a filter that prunes nothing.
            return Self::full_range(ltype);
        }
        let full = Self::full_range(ltype)?;
        if is_asc {
            // active upper bound = data.max; lower bound = full-range (never prunes)
            Ok(Self::new(ltype, true, full.min, data.max))
        } else {
            // active lower bound = data.min; upper bound = full-range
            Ok(Self::new(ltype, true, data.min, full.max))
        }
    }

    /// Converts this filter to a pair of storage-layer `MinMaxPredicate` values.
    ///
    /// Returns `[Ge(min), Le(max)]` so the scan operator can push the range down to storage.
    /// Returns an empty `Vec` when `has_min_max` is false (no rows were observed).
    pub fn to_min_max_predicates(
        &self,
        column_name: &str,
    ) -> Result<Vec<MinMaxPredicate>, crate::runtime::task::ExecutionFailure> {
        let Some((min_val, max_val)) = self.min_max_predicate_values()? else {
            return Ok(vec![]);
        };
        Ok(vec![
            MinMaxPredicate::Ge {
                column: column_name.to_string(),
                value: min_val,
            },
            MinMaxPredicate::Le {
                column: column_name.to_string(),
                value: max_val,
            },
        ])
    }

    pub fn merge_from(
        &mut self,
        other: &RuntimeMinMaxFilter,
    ) -> Result<(), crate::runtime::task::ExecutionFailure> {
        if self.ltype != other.ltype {
            return Err(crate::exec::runtime_filter::failure::contract(
                "runtime min/max filter type mismatch",
            ));
        }
        if !self.has_min_max && other.has_min_max {
            self.has_min_max = true;
            self.min = other.min.clone();
            self.max = other.max.clone();
            return Ok(());
        }
        if !other.has_min_max {
            return Ok(());
        }
        if self.min.cmp(&other.min)? == Ordering::Greater {
            self.min = other.min.clone();
        }
        if self.max.cmp(&other.max)? == Ordering::Less {
            self.max = other.max.clone();
        }
        Ok(())
    }

    #[allow(dead_code)]
    pub fn is_empty_range(&self) -> Result<bool, crate::runtime::task::ExecutionFailure> {
        if !self.has_min_max {
            return Ok(false);
        }
        Ok(self.min.cmp(&self.max)? == Ordering::Greater)
    }

    pub fn apply_to_array(
        &self,
        array: &ArrayRef,
        has_null: bool,
        check_null: bool,
        keep: &mut [bool],
    ) -> Result<(), crate::runtime::task::ExecutionFailure> {
        if !self.has_min_max {
            return Ok(());
        }
        if keep.len() != array.len() {
            return Err(crate::exec::runtime_filter::failure::contract(
                "runtime min/max selection size mismatch",
            ));
        }
        match self.ltype {
            RuntimeFilterType::Boolean => {
                let (min, max) = self.bool_range()?;
                let arr = as_array::<BooleanArray>(array, "Boolean")?;
                for (i, keep) in keep.iter_mut().enumerate().take(arr.len()) {
                    if !*keep {
                        continue;
                    }
                    if arr.is_null(i) {
                        if check_null {
                            *keep = has_null;
                        }
                        continue;
                    }
                    let v = arr.value(i);
                    if (!v & min) || (v & !max) {
                        *keep = false;
                    }
                }
            }
            RuntimeFilterType::Int8 => {
                let (min, max) = self.i8_range()?;
                let arr = as_array::<Int8Array>(array, "Int8")?;
                for (i, keep) in keep.iter_mut().enumerate().take(arr.len()) {
                    if !*keep {
                        continue;
                    }
                    if arr.is_null(i) {
                        if check_null {
                            *keep = has_null;
                        }
                        continue;
                    }
                    let v = arr.value(i);
                    if v < min || v > max {
                        *keep = false;
                    }
                }
            }
            RuntimeFilterType::Int16 => {
                let (min, max) = self.i16_range()?;
                let arr = as_array::<Int16Array>(array, "Int16")?;
                for (i, keep) in keep.iter_mut().enumerate().take(arr.len()) {
                    if !*keep {
                        continue;
                    }
                    if arr.is_null(i) {
                        if check_null {
                            *keep = has_null;
                        }
                        continue;
                    }
                    let v = arr.value(i);
                    if v < min || v > max {
                        *keep = false;
                    }
                }
            }
            RuntimeFilterType::Int32 => {
                let (min, max) = self.i32_range()?;
                let arr = as_array::<Int32Array>(array, "Int32")?;
                for (i, keep) in keep.iter_mut().enumerate().take(arr.len()) {
                    if !*keep {
                        continue;
                    }
                    if arr.is_null(i) {
                        if check_null {
                            *keep = has_null;
                        }
                        continue;
                    }
                    let v = arr.value(i);
                    if v < min || v > max {
                        *keep = false;
                    }
                }
            }
            RuntimeFilterType::Int64 => {
                let (min, max) = self.i64_range()?;
                let arr = as_array::<Int64Array>(array, "Int64")?;
                for (i, keep) in keep.iter_mut().enumerate().take(arr.len()) {
                    if !*keep {
                        continue;
                    }
                    if arr.is_null(i) {
                        if check_null {
                            *keep = has_null;
                        }
                        continue;
                    }
                    let v = arr.value(i);
                    if v < min || v > max {
                        *keep = false;
                    }
                }
            }
            RuntimeFilterType::LargeInt => {
                let (min, max) = self.i128_range()?;
                let arr = as_array::<FixedSizeBinaryArray>(array, "FixedSizeBinary(16)")?;
                if arr.value_length() != largeint::LARGEINT_BYTE_WIDTH {
                    return Err(crate::exec::runtime_filter::failure::contract(
                        "runtime min/max type mismatch for FixedSizeBinary(16)",
                    ));
                }
                for (i, keep) in keep.iter_mut().enumerate().take(arr.len()) {
                    if !*keep {
                        continue;
                    }
                    if arr.is_null(i) {
                        if check_null {
                            *keep = has_null;
                        }
                        continue;
                    }
                    let v = largeint::i128_from_be_bytes(arr.value(i))?;
                    if v < min || v > max {
                        *keep = false;
                    }
                }
            }
            RuntimeFilterType::Float32 => {
                let (min, max) = self.f32_range()?;
                let arr = as_array::<Float32Array>(array, "Float32")?;
                for (i, keep) in keep.iter_mut().enumerate().take(arr.len()) {
                    if !*keep {
                        continue;
                    }
                    if arr.is_null(i) {
                        if check_null {
                            *keep = has_null;
                        }
                        continue;
                    }
                    let v = arr.value(i);
                    if v.is_nan() || v < min || v > max {
                        *keep = false;
                    }
                }
            }
            RuntimeFilterType::Float64 => {
                let (min, max) = self.f64_range()?;
                let arr = as_array::<Float64Array>(array, "Float64")?;
                for (i, keep) in keep.iter_mut().enumerate().take(arr.len()) {
                    if !*keep {
                        continue;
                    }
                    if arr.is_null(i) {
                        if check_null {
                            *keep = has_null;
                        }
                        continue;
                    }
                    let v = arr.value(i);
                    if v.is_nan() || v < min || v > max {
                        *keep = false;
                    }
                }
            }
            RuntimeFilterType::Date32 => {
                let (min, max) = self.date32_range()?;
                let arr = as_array::<Date32Array>(array, "Date32")?;
                for (i, keep) in keep.iter_mut().enumerate().take(arr.len()) {
                    if !*keep {
                        continue;
                    }
                    if arr.is_null(i) {
                        if check_null {
                            *keep = has_null;
                        }
                        continue;
                    }
                    let v = arr.value(i);
                    if v < min || v > max {
                        *keep = false;
                    }
                }
            }
            t if t == RuntimeFilterType::TimestampMicros || t == RuntimeFilterType::TimeMicros => {
                let (min, max) = self.timestamp_range()?;
                let (values, unit) = timestamp_values(array)?;
                for (idx, (value, is_null)) in values.iter().enumerate() {
                    if !keep[idx] {
                        continue;
                    }
                    if *is_null {
                        if check_null {
                            keep[idx] = has_null;
                        }
                        continue;
                    }
                    let v = to_microseconds(*value, unit);
                    if v < min || v > max {
                        keep[idx] = false;
                    }
                }
            }
            t if is_utf8_type(&t) => {
                let (min, max) = self.utf8_range()?;
                let arr = as_array::<StringArray>(array, "Utf8")?;
                let min_bytes = min.as_bytes();
                let max_bytes = max.as_bytes();
                for (i, keep) in keep.iter_mut().enumerate().take(arr.len()) {
                    if !*keep {
                        continue;
                    }
                    if arr.is_null(i) {
                        if check_null {
                            *keep = has_null;
                        }
                        continue;
                    }
                    let bytes = arr.value(i).as_bytes();
                    if bytes < min_bytes || bytes > max_bytes {
                        *keep = false;
                    }
                }
            }
            t if is_decimal_type(&t) => {
                let (min, max) = self.decimal_range()?;
                let arr = as_array::<Decimal128Array>(array, "Decimal128")?;
                for (i, keep) in keep.iter_mut().enumerate().take(arr.len()) {
                    if !*keep {
                        continue;
                    }
                    if arr.is_null(i) {
                        if check_null {
                            *keep = has_null;
                        }
                        continue;
                    }
                    let v = arr.value(i);
                    if v < min || v > max {
                        *keep = false;
                    }
                }
            }
            _ => {
                return Err(crate::exec::runtime_filter::failure::contract(
                    format_args!("unsupported runtime min/max type: {:?}", self.ltype),
                ));
            }
        }
        Ok(())
    }

    pub fn encode_into(
        &self,
        buf: &mut Vec<u8>,
    ) -> Result<(), crate::runtime::task::ExecutionFailure> {
        buf.push(if self.has_min_max { 1 } else { 0 });
        encode_value(&self.ltype, &self.min, buf)?;
        encode_value(&self.ltype, &self.max, buf)?;
        Ok(())
    }

    pub fn decode(
        ltype: RuntimeFilterType,
        data: &[u8],
        offset: &mut usize,
    ) -> Result<Self, crate::runtime::task::ExecutionFailure> {
        let has_min_max = read_u8(data, offset)? != 0;
        let min = decode_value(&ltype, data, offset)?;
        let max = decode_value(&ltype, data, offset)?;
        Ok(Self::new(ltype, has_min_max, min, max))
    }

    fn bool_range(&self) -> Result<(bool, bool), crate::runtime::task::ExecutionFailure> {
        match (&self.min, &self.max) {
            (MinMaxValue::Bool(min), MinMaxValue::Bool(max)) => Ok((*min, *max)),
            _ => Err(crate::exec::runtime_filter::failure::contract(
                "runtime min/max bool type mismatch",
            )),
        }
    }

    fn i8_range(&self) -> Result<(i8, i8), crate::runtime::task::ExecutionFailure> {
        match (&self.min, &self.max) {
            (MinMaxValue::Int8(min), MinMaxValue::Int8(max)) => Ok((*min, *max)),
            _ => Err(crate::exec::runtime_filter::failure::contract(
                "runtime min/max int8 type mismatch",
            )),
        }
    }

    fn i16_range(&self) -> Result<(i16, i16), crate::runtime::task::ExecutionFailure> {
        match (&self.min, &self.max) {
            (MinMaxValue::Int16(min), MinMaxValue::Int16(max)) => Ok((*min, *max)),
            _ => Err(crate::exec::runtime_filter::failure::contract(
                "runtime min/max int16 type mismatch",
            )),
        }
    }

    fn i32_range(&self) -> Result<(i32, i32), crate::runtime::task::ExecutionFailure> {
        match (&self.min, &self.max) {
            (MinMaxValue::Int32(min), MinMaxValue::Int32(max)) => Ok((*min, *max)),
            _ => Err(crate::exec::runtime_filter::failure::contract(
                "runtime min/max int32 type mismatch",
            )),
        }
    }

    fn i64_range(&self) -> Result<(i64, i64), crate::runtime::task::ExecutionFailure> {
        match (&self.min, &self.max) {
            (MinMaxValue::Int64(min), MinMaxValue::Int64(max)) => Ok((*min, *max)),
            _ => Err(crate::exec::runtime_filter::failure::contract(
                "runtime min/max int64 type mismatch",
            )),
        }
    }

    fn i128_range(&self) -> Result<(i128, i128), crate::runtime::task::ExecutionFailure> {
        match (&self.min, &self.max) {
            (MinMaxValue::LargeInt(min), MinMaxValue::LargeInt(max)) => Ok((*min, *max)),
            _ => Err(crate::exec::runtime_filter::failure::contract(
                "runtime min/max int128 type mismatch",
            )),
        }
    }

    fn f32_range(&self) -> Result<(f32, f32), crate::runtime::task::ExecutionFailure> {
        match (&self.min, &self.max) {
            (MinMaxValue::Float32(min), MinMaxValue::Float32(max)) => Ok((*min, *max)),
            _ => Err(crate::exec::runtime_filter::failure::contract(
                "runtime min/max float32 type mismatch",
            )),
        }
    }

    fn f64_range(&self) -> Result<(f64, f64), crate::runtime::task::ExecutionFailure> {
        match (&self.min, &self.max) {
            (MinMaxValue::Float64(min), MinMaxValue::Float64(max)) => Ok((*min, *max)),
            _ => Err(crate::exec::runtime_filter::failure::contract(
                "runtime min/max float64 type mismatch",
            )),
        }
    }

    fn date32_range(&self) -> Result<(i32, i32), crate::runtime::task::ExecutionFailure> {
        match (&self.min, &self.max) {
            (MinMaxValue::Date32(min), MinMaxValue::Date32(max)) => Ok((*min, *max)),
            _ => Err(crate::exec::runtime_filter::failure::contract(
                "runtime min/max date32 type mismatch",
            )),
        }
    }

    fn timestamp_range(&self) -> Result<(i64, i64), crate::runtime::task::ExecutionFailure> {
        match (&self.min, &self.max) {
            (MinMaxValue::Timestamp(min), MinMaxValue::Timestamp(max)) => Ok((*min, *max)),
            _ => Err(crate::exec::runtime_filter::failure::contract(
                "runtime min/max timestamp type mismatch",
            )),
        }
    }

    fn utf8_range(&self) -> Result<(&String, &String), crate::runtime::task::ExecutionFailure> {
        match (&self.min, &self.max) {
            (MinMaxValue::Utf8(min), MinMaxValue::Utf8(max)) => Ok((min, max)),
            _ => Err(crate::exec::runtime_filter::failure::contract(
                "runtime min/max utf8 type mismatch",
            )),
        }
    }

    fn decimal_range(&self) -> Result<(i128, i128), crate::runtime::task::ExecutionFailure> {
        match (&self.min, &self.max) {
            (MinMaxValue::Decimal128(min), MinMaxValue::Decimal128(max)) => Ok((*min, *max)),
            _ => Err(crate::exec::runtime_filter::failure::contract(
                "runtime min/max decimal type mismatch",
            )),
        }
    }
}

fn as_array<'a, T: Array + 'static>(
    array: &'a ArrayRef,
    expected: &str,
) -> Result<&'a T, crate::runtime::task::ExecutionFailure> {
    array.as_any().downcast_ref::<T>().ok_or_else(|| {
        crate::exec::runtime_filter::failure::contract(format_args!(
            "runtime min/max type mismatch for {expected}"
        ))
    })
}

fn update_min_max(
    value: MinMaxValue,
    min: &mut Option<MinMaxValue>,
    max: &mut Option<MinMaxValue>,
) -> Result<(), crate::runtime::task::ExecutionFailure> {
    match min.as_ref() {
        Some(current) => {
            if current.cmp(&value)? == Ordering::Greater {
                *min = Some(value.clone());
            }
        }
        None => *min = Some(value.clone()),
    }
    match max.as_ref() {
        Some(current) => {
            if current.cmp(&value)? == Ordering::Less {
                *max = Some(value);
            }
        }
        None => *max = Some(value),
    }
    Ok(())
}

fn full_range_values(
    ltype: &RuntimeFilterType,
) -> Result<(MinMaxValue, MinMaxValue), crate::runtime::task::ExecutionFailure> {
    match *ltype {
        RuntimeFilterType::Boolean => Ok((MinMaxValue::Bool(false), MinMaxValue::Bool(true))),
        RuntimeFilterType::Int8 => Ok((MinMaxValue::Int8(i8::MIN), MinMaxValue::Int8(i8::MAX))),
        RuntimeFilterType::Int16 => {
            Ok((MinMaxValue::Int16(i16::MIN), MinMaxValue::Int16(i16::MAX)))
        }
        RuntimeFilterType::Int32 => {
            Ok((MinMaxValue::Int32(i32::MIN), MinMaxValue::Int32(i32::MAX)))
        }
        RuntimeFilterType::Int64 => {
            Ok((MinMaxValue::Int64(i64::MIN), MinMaxValue::Int64(i64::MAX)))
        }
        RuntimeFilterType::LargeInt => Ok((
            MinMaxValue::LargeInt(i128::MIN),
            MinMaxValue::LargeInt(i128::MAX),
        )),
        RuntimeFilterType::Float32 => Ok((
            MinMaxValue::Float32(f32::MIN),
            MinMaxValue::Float32(f32::MAX),
        )),
        RuntimeFilterType::Float64 => Ok((
            MinMaxValue::Float64(f64::MIN),
            MinMaxValue::Float64(f64::MAX),
        )),
        RuntimeFilterType::Date32 => {
            Ok((MinMaxValue::Date32(i32::MIN), MinMaxValue::Date32(i32::MAX)))
        }
        RuntimeFilterType::TimestampMicros | RuntimeFilterType::TimeMicros => Ok((
            MinMaxValue::Timestamp(i64::MIN),
            MinMaxValue::Timestamp(i64::MAX),
        )),
        t if is_utf8_type(&t) => Ok((
            MinMaxValue::Utf8(String::new()),
            MinMaxValue::Utf8(String::from("\u{10FFFF}")),
        )),
        RuntimeFilterType::Decimal {
            width: RuntimeDecimalWidth::Decimal32,
            ..
        } => Ok((
            MinMaxValue::Decimal128(i32::MIN as i128),
            MinMaxValue::Decimal128(i32::MAX as i128),
        )),
        RuntimeFilterType::Decimal {
            width: RuntimeDecimalWidth::Decimal64,
            ..
        } => Ok((
            MinMaxValue::Decimal128(i64::MIN as i128),
            MinMaxValue::Decimal128(i64::MAX as i128),
        )),
        RuntimeFilterType::Decimal {
            width: RuntimeDecimalWidth::Decimal128,
            ..
        } => Ok((
            MinMaxValue::Decimal128(i128::MIN),
            MinMaxValue::Decimal128(i128::MAX),
        )),
        _ => Err(crate::exec::runtime_filter::failure::contract(
            format_args!("unsupported runtime min/max type: {:?}", ltype),
        )),
    }
}

fn empty_range_values(
    ltype: &RuntimeFilterType,
) -> Result<(MinMaxValue, MinMaxValue), crate::runtime::task::ExecutionFailure> {
    match *ltype {
        RuntimeFilterType::Boolean => Ok((MinMaxValue::Bool(true), MinMaxValue::Bool(false))),
        RuntimeFilterType::Int8 => Ok((MinMaxValue::Int8(i8::MAX), MinMaxValue::Int8(i8::MIN))),
        RuntimeFilterType::Int16 => {
            Ok((MinMaxValue::Int16(i16::MAX), MinMaxValue::Int16(i16::MIN)))
        }
        RuntimeFilterType::Int32 => {
            Ok((MinMaxValue::Int32(i32::MAX), MinMaxValue::Int32(i32::MIN)))
        }
        RuntimeFilterType::Int64 => {
            Ok((MinMaxValue::Int64(i64::MAX), MinMaxValue::Int64(i64::MIN)))
        }
        RuntimeFilterType::LargeInt => Ok((
            MinMaxValue::LargeInt(i128::MAX),
            MinMaxValue::LargeInt(i128::MIN),
        )),
        RuntimeFilterType::Float32 => Ok((
            MinMaxValue::Float32(f32::MAX),
            MinMaxValue::Float32(f32::MIN),
        )),
        RuntimeFilterType::Float64 => Ok((
            MinMaxValue::Float64(f64::MAX),
            MinMaxValue::Float64(f64::MIN),
        )),
        RuntimeFilterType::Date32 => {
            Ok((MinMaxValue::Date32(i32::MAX), MinMaxValue::Date32(i32::MIN)))
        }
        RuntimeFilterType::TimestampMicros | RuntimeFilterType::TimeMicros => Ok((
            MinMaxValue::Timestamp(i64::MAX),
            MinMaxValue::Timestamp(i64::MIN),
        )),
        t if is_utf8_type(&t) => Ok((
            MinMaxValue::Utf8(String::from("\u{10FFFF}")),
            MinMaxValue::Utf8(String::new()),
        )),
        RuntimeFilterType::Decimal {
            width: RuntimeDecimalWidth::Decimal32,
            ..
        } => Ok((
            MinMaxValue::Decimal128(i32::MAX as i128),
            MinMaxValue::Decimal128(i32::MIN as i128),
        )),
        RuntimeFilterType::Decimal {
            width: RuntimeDecimalWidth::Decimal64,
            ..
        } => Ok((
            MinMaxValue::Decimal128(i64::MAX as i128),
            MinMaxValue::Decimal128(i64::MIN as i128),
        )),
        RuntimeFilterType::Decimal {
            width: RuntimeDecimalWidth::Decimal128,
            ..
        } => Ok((
            MinMaxValue::Decimal128(i128::MAX),
            MinMaxValue::Decimal128(i128::MIN),
        )),
        _ => Err(crate::exec::runtime_filter::failure::contract(
            format_args!("unsupported runtime min/max type: {:?}", ltype),
        )),
    }
}

fn decode_value(
    ltype: &RuntimeFilterType,
    data: &[u8],
    offset: &mut usize,
) -> Result<MinMaxValue, crate::runtime::task::ExecutionFailure> {
    match *ltype {
        RuntimeFilterType::Boolean => Ok(MinMaxValue::Bool(read_u8(data, offset)? != 0)),
        RuntimeFilterType::Int8 => Ok(MinMaxValue::Int8(read_i8(data, offset)?)),
        RuntimeFilterType::Int16 => Ok(MinMaxValue::Int16(read_i16_le(data, offset)?)),
        RuntimeFilterType::Int32 => Ok(MinMaxValue::Int32(read_i32_le(data, offset)?)),
        RuntimeFilterType::Int64 => Ok(MinMaxValue::Int64(read_i64_le(data, offset)?)),
        RuntimeFilterType::LargeInt => Ok(MinMaxValue::LargeInt(read_i128_le(data, offset)?)),
        RuntimeFilterType::Float32 => {
            let bits = read_i32_le(data, offset)? as u32;
            Ok(MinMaxValue::Float32(f32::from_bits(bits)))
        }
        RuntimeFilterType::Float64 => {
            let bits = read_i64_le(data, offset)? as u64;
            Ok(MinMaxValue::Float64(f64::from_bits(bits)))
        }
        RuntimeFilterType::Date32 => Ok(MinMaxValue::Date32(read_i32_le(data, offset)?)),
        RuntimeFilterType::TimestampMicros | RuntimeFilterType::TimeMicros => {
            Ok(MinMaxValue::Timestamp(read_i64_le(data, offset)?))
        }
        t if is_utf8_type(&t) => {
            let len = read_u64_le(data, offset)? as usize;
            let end = offset
                .checked_add(len)
                .filter(|end| *end <= data.len())
                .ok_or_else(|| {
                    crate::exec::runtime_filter::failure::contract("runtime min/max data truncated")
                })?;
            // Validate borrowed bytes before making an owned copy, so a codec
            // refusal retains the real small Utf8Error rather than its payload.
            let text = std::str::from_utf8(&data[*offset..end])
                .map_err(crate::exec::runtime_filter::failure::utf8)?;
            *offset = end;
            let value = text.to_owned();
            Ok(MinMaxValue::Utf8(value))
        }
        t if is_decimal_type(&t) => {
            let value = match *ltype {
                RuntimeFilterType::Decimal {
                    width: RuntimeDecimalWidth::Decimal32,
                    ..
                } => read_i32_le(data, offset)? as i128,
                RuntimeFilterType::Decimal {
                    width: RuntimeDecimalWidth::Decimal64,
                    ..
                } => read_i64_le(data, offset)? as i128,
                RuntimeFilterType::Decimal {
                    width: RuntimeDecimalWidth::Decimal128,
                    ..
                } => read_i128_le(data, offset)?,
                _ => {
                    return Err(crate::exec::runtime_filter::failure::contract(
                        format_args!("unsupported runtime min/max decimal type: {:?}", ltype),
                    ));
                }
            };
            Ok(MinMaxValue::Decimal128(value))
        }
        _ => Err(crate::exec::runtime_filter::failure::contract(
            format_args!("unsupported runtime min/max type: {:?}", ltype),
        )),
    }
}

fn encode_value(
    ltype: &RuntimeFilterType,
    value: &MinMaxValue,
    buf: &mut Vec<u8>,
) -> Result<(), crate::runtime::task::ExecutionFailure> {
    match (ltype, value) {
        (t, MinMaxValue::Bool(v)) if *t == RuntimeFilterType::Boolean => {
            buf.push(if *v { 1 } else { 0 });
        }
        (t, MinMaxValue::Int8(v)) if *t == RuntimeFilterType::Int8 => {
            buf.push(*v as u8);
        }
        (t, MinMaxValue::Int16(v)) if *t == RuntimeFilterType::Int16 => {
            buf.extend_from_slice(&v.to_le_bytes());
        }
        (t, MinMaxValue::Int32(v)) if *t == RuntimeFilterType::Int32 => {
            buf.extend_from_slice(&v.to_le_bytes());
        }
        (t, MinMaxValue::Int64(v)) if *t == RuntimeFilterType::Int64 => {
            buf.extend_from_slice(&v.to_le_bytes());
        }
        (t, MinMaxValue::LargeInt(v)) if *t == RuntimeFilterType::LargeInt => {
            buf.extend_from_slice(&v.to_le_bytes());
        }
        (t, MinMaxValue::Float32(v)) if *t == RuntimeFilterType::Float32 => {
            buf.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        (t, MinMaxValue::Float64(v)) if *t == RuntimeFilterType::Float64 => {
            buf.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        (t, MinMaxValue::Date32(v)) if *t == RuntimeFilterType::Date32 => {
            buf.extend_from_slice(&v.to_le_bytes());
        }
        (t, MinMaxValue::Timestamp(v))
            if *t == RuntimeFilterType::TimestampMicros || *t == RuntimeFilterType::TimeMicros =>
        {
            buf.extend_from_slice(&v.to_le_bytes());
        }
        (t, MinMaxValue::Utf8(v)) if is_utf8_type(t) => {
            let bytes = v.as_bytes();
            buf.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
            buf.extend_from_slice(bytes);
        }
        (t, MinMaxValue::Decimal128(v)) if is_decimal_type(t) => match *t {
            RuntimeFilterType::Decimal {
                width: RuntimeDecimalWidth::Decimal32,
                ..
            } => {
                let value = i32::try_from(*v).map_err(|source| {
                    crate::exec::runtime_filter::failure::narrow("min/max Decimal32", *v, source)
                })?;
                buf.extend_from_slice(&value.to_le_bytes());
            }
            RuntimeFilterType::Decimal {
                width: RuntimeDecimalWidth::Decimal64,
                ..
            } => {
                let value = i64::try_from(*v).map_err(|source| {
                    crate::exec::runtime_filter::failure::narrow("min/max Decimal64", *v, source)
                })?;
                buf.extend_from_slice(&value.to_le_bytes());
            }
            RuntimeFilterType::Decimal {
                width: RuntimeDecimalWidth::Decimal128,
                ..
            } => {
                buf.extend_from_slice(&v.to_le_bytes());
            }
            _ => {
                return Err(crate::exec::runtime_filter::failure::contract(
                    format_args!("unsupported runtime min/max decimal type: {:?}", t),
                ));
            }
        },
        _ => {
            return Err(crate::exec::runtime_filter::failure::contract(
                "runtime min/max encode type mismatch",
            ));
        }
    }
    Ok(())
}

fn read_i128_le(
    data: &[u8],
    offset: &mut usize,
) -> Result<i128, crate::runtime::task::ExecutionFailure> {
    if data.len() < *offset + 16 {
        return Err(crate::exec::runtime_filter::failure::contract(
            "runtime min/max data truncated",
        ));
    }
    let mut buf = [0u8; 16];
    buf.copy_from_slice(&data[*offset..*offset + 16]);
    *offset += 16;
    Ok(i128::from_le_bytes(buf))
}

fn timestamp_values(
    array: &ArrayRef,
) -> Result<(Vec<(i64, bool)>, TimeUnit), crate::runtime::task::ExecutionFailure> {
    match array.data_type() {
        DataType::Timestamp(unit, _) => match unit {
            TimeUnit::Second => {
                let arr = as_array::<TimestampSecondArray>(array, "TimestampSecond")?;
                Ok((
                    (0..arr.len())
                        .map(|i| (arr.value(i), arr.is_null(i)))
                        .collect(),
                    *unit,
                ))
            }
            TimeUnit::Millisecond => {
                let arr = as_array::<TimestampMillisecondArray>(array, "TimestampMillisecond")?;
                Ok((
                    (0..arr.len())
                        .map(|i| (arr.value(i), arr.is_null(i)))
                        .collect(),
                    *unit,
                ))
            }
            TimeUnit::Microsecond => {
                let arr = as_array::<TimestampMicrosecondArray>(array, "TimestampMicrosecond")?;
                Ok((
                    (0..arr.len())
                        .map(|i| (arr.value(i), arr.is_null(i)))
                        .collect(),
                    *unit,
                ))
            }
            TimeUnit::Nanosecond => {
                let arr = as_array::<TimestampNanosecondArray>(array, "TimestampNanosecond")?;
                Ok((
                    (0..arr.len())
                        .map(|i| (arr.value(i), arr.is_null(i)))
                        .collect(),
                    *unit,
                ))
            }
        },
        _ => Err(crate::exec::runtime_filter::failure::contract(
            "runtime min/max timestamp type mismatch",
        )),
    }
}

fn to_microseconds(value: i64, unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => value.saturating_mul(1_000_000),
        TimeUnit::Millisecond => value.saturating_mul(1_000),
        TimeUnit::Microsecond => value,
        TimeUnit::Nanosecond => value / 1_000,
    }
}

fn is_utf8_type(ltype: &RuntimeFilterType) -> bool {
    matches!(*ltype, RuntimeFilterType::Utf8)
}

fn is_decimal_type(ltype: &RuntimeFilterType) -> bool {
    matches!(*ltype, RuntimeFilterType::Decimal { .. })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::Int32Array;

    use super::{MinMaxValue, RuntimeMinMaxFilter};
    use crate::exec::min_max_predicate::MinMaxPredicateValue;
    use crate::exec::runtime_filter::RuntimeFilterType;
    use novarocks_functions::largeint;

    #[test]
    fn test_largeint_min_max_from_arrays() {
        let array = largeint::array_from_i128(&[
            Some(10),
            Some(-3),
            None,
            Some(i128::MAX - 1),
            Some(i128::MIN + 2),
        ])
        .unwrap();
        let filter =
            RuntimeMinMaxFilter::from_arrays(RuntimeFilterType::LargeInt, &[array]).unwrap();
        match (filter.min(), filter.max()) {
            (MinMaxValue::LargeInt(min), MinMaxValue::LargeInt(max)) => {
                assert_eq!(*min, i128::MIN + 2);
                assert_eq!(*max, i128::MAX - 1);
            }
            (min, max) => panic!("unexpected largeint min/max: min={:?} max={:?}", min, max),
        }
    }

    #[test]
    fn test_largeint_min_max_encode_decode() {
        let filter = RuntimeMinMaxFilter::new(
            RuntimeFilterType::LargeInt,
            true,
            MinMaxValue::LargeInt(i128::MIN + 123),
            MinMaxValue::LargeInt(i128::MAX - 456),
        );
        let mut encoded = Vec::new();
        filter.encode_into(&mut encoded).unwrap();
        let mut offset = 0usize;
        let decoded =
            RuntimeMinMaxFilter::decode(RuntimeFilterType::LargeInt, &encoded, &mut offset)
                .unwrap();
        assert_eq!(offset, encoded.len());
        match decoded.min_max_predicate_values().unwrap() {
            Some((MinMaxPredicateValue::LargeInt(min), MinMaxPredicateValue::LargeInt(max))) => {
                assert_eq!(min, i128::MIN + 123);
                assert_eq!(max, i128::MAX - 456);
            }
            other => panic!("unexpected literal bounds: {:?}", other),
        }
    }

    #[test]
    fn decimal_min_max_predicate_values_use_runtime_type_precision_scale() {
        let filter = RuntimeMinMaxFilter::new(
            RuntimeFilterType::Decimal {
                width: crate::exec::runtime_filter::RuntimeDecimalWidth::Decimal64,
                precision: Some(18),
                scale: Some(2),
            },
            true,
            MinMaxValue::Decimal128(123),
            MinMaxValue::Decimal128(456),
        );
        match filter.min_max_predicate_values().unwrap() {
            Some((
                MinMaxPredicateValue::Decimal128 {
                    value: min,
                    precision,
                    scale,
                },
                MinMaxPredicateValue::Decimal128 { value: max, .. },
            )) => {
                assert_eq!(min, 123);
                assert_eq!(max, 456);
                assert_eq!(precision, 18);
                assert_eq!(scale, 2);
            }
            other => panic!("unexpected decimal min/max predicate values: {other:?}"),
        }
    }

    #[test]
    fn test_largeint_apply_to_array() {
        let filter = RuntimeMinMaxFilter::new(
            RuntimeFilterType::LargeInt,
            true,
            MinMaxValue::LargeInt(0),
            MinMaxValue::LargeInt(10),
        );
        let array =
            largeint::array_from_i128(&[Some(-1), Some(0), Some(8), Some(11), None]).unwrap();
        let mut keep = vec![true; 5];
        filter
            .apply_to_array(&array, false, true, &mut keep)
            .unwrap();
        assert_eq!(keep, vec![false, true, true, false, false]);
    }

    #[test]
    fn test_largeint_apply_to_array_with_null_allowed() {
        let filter = RuntimeMinMaxFilter::new(
            RuntimeFilterType::LargeInt,
            true,
            MinMaxValue::LargeInt(0),
            MinMaxValue::LargeInt(10),
        );
        let array = largeint::array_from_i128(&[Some(3), None]).unwrap();
        let mut keep = vec![true; 2];
        filter
            .apply_to_array(&array, true, true, &mut keep)
            .unwrap();
        assert_eq!(keep, vec![true, true]);
    }

    #[test]
    fn test_largeint_apply_to_array_type_mismatch() {
        let filter = RuntimeMinMaxFilter::new(
            RuntimeFilterType::LargeInt,
            true,
            MinMaxValue::LargeInt(0),
            MinMaxValue::LargeInt(10),
        );
        let mut builder = arrow::array::FixedSizeBinaryBuilder::with_capacity(2, 8);
        builder.append_value([0u8; 8]).unwrap();
        builder.append_value([1u8; 8]).unwrap();
        let wrong_width = Arc::new(builder.finish()) as arrow::array::ArrayRef;
        let mut keep = vec![true; 2];
        let err = filter
            .apply_to_array(&wrong_width, false, true, &mut keep)
            .unwrap_err();
        assert!(err.to_string().contains("FixedSizeBinary(16)"));
    }

    #[test]
    fn topn_min_max_asc_is_one_sided_upper_bound() {
        // top groups seen so far = {5,6,7,8,9} (does NOT yet include small keys 0..4)
        let groups: arrow::array::ArrayRef = Arc::new(Int32Array::from(vec![5, 6, 7, 8, 9]));
        let f = RuntimeMinMaxFilter::from_array_one_sided(RuntimeFilterType::Int32, &groups, true)
            .unwrap();
        let scan: arrow::array::ArrayRef =
            Arc::new(Int32Array::from((0..=12).collect::<Vec<i32>>()));
        let mut keep = vec![true; 13];
        f.apply_to_array(&scan, false, false, &mut keep).unwrap();
        // ASC: only upper bound (max=9) active; the lower bound must NOT prune small keys
        for k in 0..=9 {
            assert!(keep[k as usize], "ASC must keep small key {k}");
        }
        for k in 10..=12 {
            assert!(!keep[k as usize], "ASC must prune {k} > max");
        }
    }

    #[test]
    fn topn_min_max_desc_is_one_sided_lower_bound() {
        let groups: arrow::array::ArrayRef = Arc::new(Int32Array::from(vec![5, 6, 7, 8, 9]));
        let f = RuntimeMinMaxFilter::from_array_one_sided(RuntimeFilterType::Int32, &groups, false)
            .unwrap();
        let scan: arrow::array::ArrayRef =
            Arc::new(Int32Array::from((0..=12).collect::<Vec<i32>>()));
        let mut keep = vec![true; 13];
        f.apply_to_array(&scan, false, false, &mut keep).unwrap();
        // DESC: only lower bound (min=5) active
        for k in 0..=4 {
            assert!(!keep[k as usize], "DESC must prune {k} < min");
        }
        for k in 5..=12 {
            assert!(keep[k as usize], "DESC must keep {k} >= min");
        }
    }
}

#[cfg(test)]
mod codec_source_properties {
    use super::*;
    use novarocks_failure_types::{FailureClass, FailureProjection};
    #[test]
    fn borrowed_utf8_validation_retains_the_actual_small_source_and_checks_extent_before_copy() {
        let mut bytes = 1u64.to_le_bytes().to_vec();
        bytes.push(0xff);
        let error = decode_value(&RuntimeFilterType::Utf8, &bytes, &mut 0).unwrap_err();
        assert_eq!(error.failure_fact().class(), FailureClass::Invariant);
        assert_eq!(error.failure_fact().reason().code(), 549);
        let mut source: &(dyn std::error::Error + 'static) = &error;
        while !source.is::<std::str::Utf8Error>() {
            source = source.source().expect("actual UTF8 source retained");
        }
        let error =
            decode_value(&RuntimeFilterType::Utf8, &u64::MAX.to_le_bytes(), &mut 0).unwrap_err();
        assert_eq!(error.failure_fact().class(), FailureClass::Invariant);
        assert_eq!(error.failure_fact().reason().code(), 546);
        assert!(error.failure_fact().resource().is_none());
    }
}
