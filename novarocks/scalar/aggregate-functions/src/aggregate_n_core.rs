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
//! Original N admission, stable sort and scalar codec, over explicit storage.
use super::aggregate_by_core::ByEncodeBuffer;
use allocator_api2::vec::Vec as ScalarVec;
use arrow_array::{Array, ArrayRef, BinaryArray, LargeBinaryArray, LargeStringArray, StringArray};
use arrow_buffer::i256;
use arrow_schema::DataType;
use novarocks_functions::aggregate_scalar::{
    self as scalar, AggScalarValue, ExtremaDirection, ScalarStateAllocator, ScalarWork,
    TrackedAggScalarValue,
};
use std::cmp::Ordering;
#[path = "aggregate_n_source_failure.rs"]
mod source_failure;

const MAX_TOP_N: i64 = 10_000;

/// Decoded N state containing its source slot and allocator-owned values.
#[expect(
    type_alias_bounds,
    reason = "The allocator bound is required to form the decoded allocator-backed values"
)]
pub type DecodedNValue<A: ScalarStateAllocator> =
    Option<(usize, ScalarVec<TrackedAggScalarValue<A>, A>)>;

/// Source-qualified consumers provide an owned scope around the original sort.
/// This interface does not itself grant memory or cover other N operations.
pub trait NSortResources {
    type Reservation;
    fn before_sort(
        &mut self,
        len: usize,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<Self::Reservation, novarocks_functions::KernelFailure>;

    /// Optional source work around a reached comparison. The normal scalar
    /// comparator produces a partial-order value without allocating a diagnostic;
    /// its production adapter needs no per-comparison memory grant.
    fn before_comparison(
        &mut self,
        _work: &mut ScalarWork<'_, '_>,
    ) -> Result<Option<Self::Reservation>, novarocks_functions::KernelFailure> {
        Ok(None)
    }
}
struct NoopSortResources;
impl NSortResources for NoopSortResources {
    type Reservation = ();
    fn before_sort(
        &mut self,
        _len: usize,
        _work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        Ok(())
    }
}
/// A reached decimal codec call owns its external scope until the original
/// call and its temporary output end. Default callers add no observations.
pub trait NCodecResources {
    type Reservation;
    fn before_decimal256_format(
        &mut self,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<Self::Reservation, novarocks_functions::KernelFailure>;
    fn after_decimal256_format(
        &mut self,
        _text: &str,
        _capacity: usize,
        _work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        Ok(())
    }
    fn before_decimal256_parse(
        &mut self,
        text_bytes: usize,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<Self::Reservation, novarocks_functions::KernelFailure>;
    fn after_decimal256_parse(
        &mut self,
        _work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        Ok(())
    }
}
struct NoopCodecResources;
impl NCodecResources for NoopCodecResources {
    type Reservation = ();
    fn before_decimal256_format(
        &mut self,
        _work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        Ok(())
    }
    fn before_decimal256_parse(
        &mut self,
        _text_bytes: usize,
        _work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        Ok(())
    }
}
#[derive(Debug)]
pub struct NState<A: ScalarStateAllocator> {
    pub allocator: A,
    pub initialized: bool,
    pub limit: usize,
    pub values: ScalarVec<TrackedAggScalarValue<A>, A>,
    pub failed: bool,
    payload_bytes: usize,
}
impl<A: ScalarStateAllocator> NState<A> {
    pub fn new(allocator: A) -> Self {
        Self {
            values: ScalarVec::new_in(allocator.clone()),
            allocator,
            initialized: false,
            limit: 0,
            failed: false,
            payload_bytes: 0,
        }
    }
    pub fn retained_bytes(&self) -> usize {
        self.values.capacity() * std::mem::size_of::<TrackedAggScalarValue<A>>()
            + self.payload_bytes
    }
    pub fn latch_failure(&mut self) {
        self.failed = true;
        self.payload_bytes = 0;
        self.values = ScalarVec::new_in(self.allocator.clone());
    }
    pub fn init_limit_if_needed(
        &mut self,
        limit: usize,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        if !self.initialized {
            self.initialized = true;
            self.limit = limit;
            return Ok(());
        }
        if self.limit != limit {
            return Err(source_failure::value(format_args!(
                "min_n/max_n limit mismatch while merging states: {} vs {}",
                self.limit, limit
            )));
        }
        Ok(())
    }
    pub fn update_from_arrays(
        &mut self,
        values: &ArrayRef,
        value_row: usize,
        limits: &ArrayRef,
        limit_row: usize,
        keep_smallest: bool,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        self.update_from_arrays_with_sort_resources(
            values,
            value_row,
            limits,
            limit_row,
            keep_smallest,
            &mut NoopSortResources,
            work,
        )
    }
    pub fn update_from_arrays_with_sort_resources<R: NSortResources>(
        &mut self,
        values: &ArrayRef,
        value_row: usize,
        limits: &ArrayRef,
        limit_row: usize,
        keep_smallest: bool,
        resources: &mut R,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        if value_row >= values.len() || limit_row >= limits.len() {
            return Err(source_failure::contract(
                "min/max Top N input address is out of bounds",
            ));
        }
        if limits.is_null(limit_row)
            || values.is_null(value_row)
            || limits.data_type() == &DataType::Null
            || values.data_type() == &DataType::Null
        {
            return Ok(());
        }
        if !self.initialized {
            self.init_limit_if_needed(parse_limit(limits, limit_row, work)?)?;
        }
        let Some(value) =
            scalar::tracked_scalar_from_array(values, value_row, &self.allocator, work)?
        else {
            return Ok(());
        };
        self.push_value_with_sort_resources(value, keep_smallest, resources, work)
    }
    pub fn merge_from_array(
        &mut self,
        array: &ArrayRef,
        row: usize,
        keep_smallest: bool,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        self.merge_from_array_with_sort_resources(
            array,
            row,
            keep_smallest,
            &mut NoopSortResources,
            work,
        )
    }
    pub fn merge_from_array_with_sort_resources<R: NSortResources>(
        &mut self,
        array: &ArrayRef,
        row: usize,
        keep_smallest: bool,
        resources: &mut R,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        self.merge_from_array_with_resources(
            array,
            row,
            keep_smallest,
            resources,
            &mut NoopCodecResources,
            work,
        )
    }
    pub fn merge_from_array_with_resources<S: NSortResources, C: NCodecResources>(
        &mut self,
        array: &ArrayRef,
        row: usize,
        keep_smallest: bool,
        sort_resources: &mut S,
        codec_resources: &mut C,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        let Some((limit, values)) = decode_payload_at_with_codec_resources(
            array,
            row,
            &self.allocator,
            codec_resources,
            work,
        )?
        else {
            return Ok(());
        };
        if limit == 0 {
            return Ok(());
        }
        self.init_limit_if_needed(limit)?;
        for value in values {
            work.step()?;
            self.push_value_with_sort_resources(value, keep_smallest, sort_resources, work)?;
        }
        Ok(())
    }
    fn sort_values<R: NSortResources>(
        &mut self,
        direction: ExtremaDirection,
        resources: &mut R,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        work.flush()?;
        let lease = resources.before_sort(self.values.len(), work)?;
        let mut primary = None;
        self.values.sort_by(|left, right| {
            if primary.is_some() {
                return Ordering::Equal;
            }
            let comparison_lease = match resources.before_comparison(work) {
                Ok(lease) => lease,
                Err(cause) => {
                    primary = Some(cause);
                    return Ordering::Equal;
                }
            };
            let ordering = match direction.compare_tracked(left, right, work) {
                Ok(order) => match direction {
                    ExtremaDirection::Minimum => order,
                    ExtremaDirection::Maximum => order.reverse(),
                },
                Err(error) => {
                    primary = Some(error);
                    Ordering::Equal
                }
            };
            drop(comparison_lease);
            ordering
        });
        // The library's scratch has ended before the caller's owned scope.
        drop(lease);
        if let Some(error) = primary {
            return Err(error);
        }
        work.flush()?;
        Ok(())
    }
    pub fn push_value(
        &mut self,
        value: TrackedAggScalarValue<A>,
        keep_smallest: bool,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        self.push_value_with_sort_resources(value, keep_smallest, &mut NoopSortResources, work)
    }
    pub fn push_value_with_sort_resources<R: NSortResources>(
        &mut self,
        value: TrackedAggScalarValue<A>,
        keep_smallest: bool,
        resources: &mut R,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        if self.limit == 0 {
            return Ok(());
        }
        work.flush()?;
        self.values.try_reserve(1).map_err(|source| {
            self.values
                .allocator()
                .scalar_allocation_error("reserve min_n/max_n values", source)
        })?;
        work.flush()?;
        let retained = scalar::tracked_scalar_heap_capacity(&value, work)?;
        self.values.push(value);
        self.payload_bytes = self
            .payload_bytes
            .checked_add(retained)
            .ok_or(novarocks_functions::KernelFailure::ResourceExhausted)?;
        let direction = if keep_smallest {
            ExtremaDirection::Minimum
        } else {
            ExtremaDirection::Maximum
        };
        self.sort_values(direction, resources, work)?;
        if self.values.len() > self.limit {
            for value in &self.values[self.limit..] {
                work.step()?;
                self.payload_bytes -= scalar::tracked_scalar_heap_capacity(value, work)?;
            }
            work.flush()?;
            self.values.truncate(self.limit);
            work.flush()?;
        }
        Ok(())
    }
    pub fn serialize<B: ByEncodeBuffer>(
        &self,
        out: &mut B,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        self.serialize_with_codec_resources(out, &mut NoopCodecResources, work)
    }
    pub fn serialize_with_codec_resources<B: ByEncodeBuffer, R: NCodecResources>(
        &self,
        out: &mut B,
        resources: &mut R,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        out.append(
            &source_failure::encoded_len(source_failure::Length::Limit, self.limit)?.to_le_bytes(),
            work,
        )?;
        out.append(
            &source_failure::encoded_len(source_failure::Length::Count, self.values.len())?
                .to_le_bytes(),
            work,
        )?;
        for value in &self.values {
            work.step()?;
            encode_scalar(out, value, resources, work)?;
        }
        Ok(())
    }
    pub fn output(
        &self,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<Option<AggScalarValue>, novarocks_functions::KernelFailure> {
        if self.values.is_empty() {
            return Ok(None);
        }
        let mut list = Vec::with_capacity(self.values.len());
        for value in &self.values {
            work.step()?;
            list.push(Some(scalar::tracked_scalar_to_output(value, work)?));
        }
        Ok(Some(AggScalarValue::List(list)))
    }
}
pub fn parse_limit(
    array: &ArrayRef,
    row: usize,
    work: &mut ScalarWork<'_, '_>,
) -> Result<usize, novarocks_functions::KernelFailure> {
    let Some(value) = scalar::scalar_from_array(array, row, work)? else {
        return Err(source_failure::value("min_n/max_n limit cannot be null"));
    };
    let AggScalarValue::Int64(value) = value else {
        return Err(source_failure::contract(
            "min_n/max_n limit must be integer",
        ));
    };
    if !(1..=MAX_TOP_N).contains(&value) {
        return Err(source_failure::argument(format_args!(
            "min/max number of values must be between 1 and {MAX_TOP_N}, got {value}"
        )));
    }
    usize::try_from(value).map_err(source_failure::numeric_conversion)
}
pub fn decode_payload_at<A: ScalarStateAllocator>(
    array: &ArrayRef,
    row: usize,
    allocator: &A,
    work: &mut ScalarWork<'_, '_>,
) -> Result<DecodedNValue<A>, novarocks_functions::KernelFailure> {
    decode_payload_at_with_codec_resources(array, row, allocator, &mut NoopCodecResources, work)
}
pub fn decode_payload_at_with_codec_resources<A: ScalarStateAllocator, R: NCodecResources>(
    array: &ArrayRef,
    row: usize,
    allocator: &A,
    resources: &mut R,
    work: &mut ScalarWork<'_, '_>,
) -> Result<DecodedNValue<A>, novarocks_functions::KernelFailure> {
    work.step()?;
    let payload = match array.data_type() {
        DataType::Binary => {
            let array = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| {
                    source_failure::contract("min_n/max_n merge input must be BinaryArray")
                })?;
            (!array.is_null(row)).then_some(array.value(row))
        }
        DataType::Utf8 => {
            let array = array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| {
                    source_failure::contract("min_n/max_n merge input must be StringArray")
                })?;
            (!array.is_null(row)).then_some(array.value(row).as_bytes())
        }
        DataType::LargeBinary => {
            let array = array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or_else(|| {
                    source_failure::contract("min_n/max_n merge input must be LargeBinaryArray")
                })?;
            (!array.is_null(row)).then_some(array.value(row))
        }
        DataType::LargeUtf8 => {
            let array = array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| {
                    source_failure::contract("min_n/max_n merge input must be LargeStringArray")
                })?;
            (!array.is_null(row)).then_some(array.value(row).as_bytes())
        }
        other => {
            return Err(source_failure::contract(format_args!(
                "min_n/max_n merge input must be binary-like, got {:?}",
                other
            )));
        }
    };
    let Some(payload) = payload else {
        return Ok(None);
    };

    let mut pos = 0usize;
    let limit = read_u32(payload, &mut pos, "limit")? as usize;
    let count = read_u32(payload, &mut pos, "count")? as usize;
    let mut values = scalar::aggregate_vec_with_capacity(
        allocator,
        count,
        "reserve decoded min_n/max_n values",
        work,
    )?;
    for _ in 0..count {
        work.step()?;
        values.push(decode_scalar(
            payload, &mut pos, allocator, resources, work,
        )?);
    }
    Ok(Some((limit, values)))
}

fn read_u32(
    bytes: &[u8],
    pos: &mut usize,
    label: &str,
) -> Result<u32, novarocks_functions::KernelFailure> {
    need_len(bytes, *pos, 4, label)?;
    let value = u32::from_le_bytes(
        bytes[*pos..*pos + 4]
            .try_into()
            .map_err(|source| source_failure::slice(label, source))?,
    );
    *pos += 4;
    Ok(value)
}

fn need_len(
    bytes: &[u8],
    pos: usize,
    need: usize,
    label: &str,
) -> Result<(), novarocks_functions::KernelFailure> {
    if pos.checked_add(need).is_none_or(|end| end > bytes.len()) {
        return Err(source_failure::malformed(format_args!(
            "min_n/max_n decode {} overflow: pos={} need={} len={}",
            label,
            pos,
            need,
            bytes.len()
        )));
    }
    Ok(())
}

fn encode_scalar<A: ScalarStateAllocator, B: ByEncodeBuffer, R: NCodecResources>(
    out: &mut B,
    value: &TrackedAggScalarValue<A>,
    resources: &mut R,
    work: &mut ScalarWork<'_, '_>,
) -> Result<(), novarocks_functions::KernelFailure> {
    work.step()?;
    match value {
        TrackedAggScalarValue::Bool(v) => {
            out.push(1)?;
            out.push(if *v { 1 } else { 0 })?;
        }
        TrackedAggScalarValue::Int64(v) => {
            out.push(2)?;
            out.append(&v.to_le_bytes(), work)?;
        }
        TrackedAggScalarValue::Float64(v) => {
            out.push(3)?;
            out.append(&v.to_bits().to_le_bytes(), work)?;
        }
        TrackedAggScalarValue::Utf8(v) => {
            out.push(4)?;
            let len = source_failure::encoded_len(source_failure::Length::Utf8, v.len())?;
            out.append(&len.to_le_bytes(), work)?;
            out.append(v, work)?;
        }
        TrackedAggScalarValue::Date32(v) => {
            out.push(5)?;
            out.append(&v.to_le_bytes(), work)?;
        }
        TrackedAggScalarValue::Timestamp(v) => {
            out.push(6)?;
            out.append(&v.to_le_bytes(), work)?;
        }
        TrackedAggScalarValue::Decimal128(v) => {
            out.push(7)?;
            out.append(&v.to_le_bytes(), work)?;
        }
        TrackedAggScalarValue::Decimal256(v) => {
            out.push(11)?;
            let lease = resources.before_decimal256_format(work)?;
            // |i256| < 10^77, so sign plus decimal magnitude fits 78 bytes.
            // Own this one output allocation before the SDK's chunked Display
            // writes; its text and the original codec/drop order stay the same.
            let mut text = String::with_capacity(78);
            use std::fmt::Write as _;
            write!(&mut text, "{v}")
                .expect("a Display implementation returned an error unexpectedly");
            resources.after_decimal256_format(&text, text.capacity(), work)?;
            let len = source_failure::encoded_len(source_failure::Length::DecimalText, text.len())?;
            out.append(&len.to_le_bytes(), work)?;
            out.append(text.as_bytes(), work)?;
            // The returned OWN String ends before either reservation.
            // On an error, reverse declaration order preserves the same rule.
            drop(text);
            drop(lease);
        }
        other => {
            return Err(source_failure::contract(format_args!(
                "min_n/max_n does not support serialized value {:?}",
                other
            )));
        }
    }
    Ok(())
}

fn decode_scalar<A: ScalarStateAllocator, R: NCodecResources>(
    bytes: &[u8],
    pos: &mut usize,
    allocator: &A,
    resources: &mut R,
    work: &mut ScalarWork<'_, '_>,
) -> Result<TrackedAggScalarValue<A>, novarocks_functions::KernelFailure> {
    work.step()?;
    need_len(bytes, *pos, 1, "tag")?;
    let tag = bytes[*pos];
    *pos += 1;
    match tag {
        1 => {
            need_len(bytes, *pos, 1, "bool")?;
            let value = bytes[*pos] != 0;
            *pos += 1;
            Ok(TrackedAggScalarValue::Bool(value))
        }
        2 => {
            need_len(bytes, *pos, 8, "int64")?;
            let value = i64::from_le_bytes(
                bytes[*pos..*pos + 8]
                    .try_into()
                    .map_err(|source| source_failure::slice("int64", source))?,
            );
            *pos += 8;
            Ok(TrackedAggScalarValue::Int64(value))
        }
        3 => {
            need_len(bytes, *pos, 8, "float64")?;
            let bits = u64::from_le_bytes(
                bytes[*pos..*pos + 8]
                    .try_into()
                    .map_err(|source| source_failure::slice("float64", source))?,
            );
            *pos += 8;
            Ok(TrackedAggScalarValue::Float64(f64::from_bits(bits)))
        }
        4 => {
            let len = read_u32(bytes, pos, "utf8_len")? as usize;
            need_len(bytes, *pos, len, "utf8")?;
            let raw = &bytes[*pos..*pos + len];
            for _ in raw {
                work.step()?;
            }
            work.flush()?;
            std::str::from_utf8(raw).map_err(|source| source_failure::utf8("utf8", source))?;
            let value = scalar::scalar_bytes(allocator.clone(), raw, work)?;
            *pos += len;
            Ok(TrackedAggScalarValue::Utf8(
                scalar::ScalarSlice::from_exact(value),
            ))
        }
        5 => {
            need_len(bytes, *pos, 4, "date32")?;
            let value = i32::from_le_bytes(
                bytes[*pos..*pos + 4]
                    .try_into()
                    .map_err(|source| source_failure::slice("date32", source))?,
            );
            *pos += 4;
            Ok(TrackedAggScalarValue::Date32(value))
        }
        6 => {
            need_len(bytes, *pos, 8, "timestamp")?;
            let value = i64::from_le_bytes(
                bytes[*pos..*pos + 8]
                    .try_into()
                    .map_err(|source| source_failure::slice("timestamp", source))?,
            );
            *pos += 8;
            Ok(TrackedAggScalarValue::Timestamp(value))
        }
        7 => {
            need_len(bytes, *pos, 16, "decimal128")?;
            let value = i128::from_le_bytes(
                bytes[*pos..*pos + 16]
                    .try_into()
                    .map_err(|source| source_failure::slice("decimal128", source))?,
            );
            *pos += 16;
            Ok(TrackedAggScalarValue::Decimal128(value))
        }
        11 => {
            let len = read_u32(bytes, pos, "decimal256_len")? as usize;
            need_len(bytes, *pos, len, "decimal256")?;
            for _ in &bytes[*pos..*pos + len] {
                work.step()?;
            }
            work.flush()?;
            let text = std::str::from_utf8(&bytes[*pos..*pos + len])
                .map_err(|source| source_failure::utf8("decimal256", source))?;
            *pos += len;
            let lease = resources.before_decimal256_parse(text.len(), work)?;
            let value = text
                .parse::<i256>()
                .map_err(source_failure::decimal_parse)?;
            resources.after_decimal256_parse(work)?;
            drop(lease);
            Ok(TrackedAggScalarValue::Decimal256(value))
        }
        other => Err(source_failure::malformed(format_args!(
            "min_n/max_n decode unknown tag {}",
            other
        ))),
    }
}

#[cfg(test)]
#[path = "aggregate_n_core/sort_resource_tests.rs"]
mod sort_resource_tests;

#[cfg(test)]
#[path = "aggregate_n_core/comparison_resource_tests.rs"]
mod comparison_resource_tests;
