// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Compact the selected keys of the installed string dictionary carriers.

use super::{extent, reserve, sort};
use crate::{
    ByteLayout, ValueError, ValueFailure, ValueViolation, arrow_raw,
    build::{ValueBuilder, WriteFailure},
    control::{Growth, Work},
};
use arrow_array::{
    Array, ArrayRef, DictionaryArray, Int32Array, LargeStringArray, StringArray, types::Int32Type,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow_schema::DataType;
use novarocks_failure_types::RepresentationBoundary;
use novarocks_scalar_types::owned_resources::layout::arc_layout;
use std::{alloc::Layout, sync::Arc};

pub fn is_string_dictionary(ty: &DataType) -> bool {
    matches!(ty, DataType::Dictionary(key, value)
        if key.as_ref() == &DataType::Int32
            && matches!(value.as_ref(), DataType::Utf8 | DataType::LargeUtf8))
}

pub(super) fn offset_buffers(values: &ArrayRef) -> Result<(&Buffer, &Buffer), ValueError> {
    if let Some(values) = values.as_any().downcast_ref::<StringArray>() {
        return Ok((values.offsets().inner().inner(), values.values()));
    }
    if let Some(values) = values.as_any().downcast_ref::<LargeStringArray>() {
        return Ok((values.offsets().inner().inner(), values.values()));
    }
    Err(ValueError::Invariant(ValueViolation::Carrier))
}

fn values_identity(values: &ArrayRef) -> usize {
    Arc::as_ptr(values).cast::<()>() as usize
}

fn key_at(key: i32, values: &ArrayRef) -> Result<usize, ValueError> {
    usize::try_from(key)
        .ok()
        .filter(|&key| key < values.len())
        .ok_or(ValueError::Invariant(ValueViolation::Bounds))
}

pub(super) struct BottomPlan {
    identity: usize,
    source: usize,
    selected: Vec<usize>,
    bytes: usize,
}

impl BottomPlan {
    pub(super) const fn copied_body_bytes(&self) -> usize {
        self.bytes
    }
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct PackedRange {
    pub(super) base: usize,
    pub(super) start: usize,
    pub(super) end: usize,
    pub(super) bottom: usize,
    pub(super) destination: usize,
}

/// Sort real keys across all occurrences of the same bottom. This plan is
/// temporary and never allocates from the range of possible original keys.
pub(super) fn plan_bottoms<E>(
    sources: &[ArrayRef],
    growth: &mut Growth<'_, E>,
    work: &mut Work<'_, E>,
) -> Result<(Vec<BottomPlan>, Vec<PackedRange>), ValueFailure<E>> {
    let mut count = 0usize;
    for source in sources {
        work(1).map_err(ValueFailure::Caller)?;
        if is_string_dictionary(source.data_type()) {
            count = count
                .checked_add(source.len())
                .and_then(|n| n.checked_add(1))
                .ok_or_else(|| extent(None))?;
        }
    }
    let mut uses = Vec::new();
    reserve(&mut uses, count, growth)?;
    for (leaf, source) in sources.iter().enumerate() {
        work(1).map_err(ValueFailure::Caller)?;
        if is_string_dictionary(source.data_type()) {
            let (keys, values) = arrow_raw::source_dictionary(source)?;
            let identity = values_identity(values);
            // Keep even a dictionary whose actual key domain is all NULL.
            uses.push((identity, None, leaf));
            for key in keys.iter() {
                work(1).map_err(ValueFailure::Caller)?;
                if let Some(key) = key {
                    uses.push((identity, Some(key_at(key, values)?), leaf));
                }
            }
        }
    }
    sort(&mut uses, growth, work)?;
    let mut output = Vec::new();
    reserve(&mut output, sources.len(), growth)?;
    let mut ranges = Vec::<PackedRange>::new();
    reserve(&mut ranges, uses.len(), growth)?;
    for entries in uses.chunk_by(|left, right| left.0 == right.0) {
        let (identity, _, ordinal) = entries[0];
        let (_, values) = arrow_raw::source_dictionary(&sources[ordinal])?;
        let mut selected = Vec::new();
        reserve(&mut selected, entries.len(), growth)?;
        let mut bytes = 0usize;
        for (_, key, _) in entries.iter().copied() {
            work(1).map_err(ValueFailure::Caller)?;
            if let Some(key) = key
                && selected.last() != Some(&key)
            {
                selected.push(key);
                if let Some(arrow_raw::ByteSpan::Region {
                    buffer,
                    offset,
                    len,
                }) = arrow_raw::byte_span(values.as_ref(), key)?
                    && len != 0
                {
                    let base = buffer.data_ptr().as_ptr() as usize;
                    let start = buffer
                        .ptr_offset()
                        .checked_add(offset)
                        .ok_or_else(|| extent(None))?;
                    let end = start.checked_add(len).ok_or_else(|| extent(None))?;
                    let bottom = output.len();
                    if let Some(before) = ranges.last_mut()
                        && before.bottom == bottom
                        && before.base == base
                        && before.end == start
                    {
                        before.end = end;
                    } else {
                        ranges.push(PackedRange {
                            base,
                            start,
                            end,
                            bottom,
                            destination: bytes,
                        });
                    }
                    bytes = bytes.checked_add(len).ok_or_else(|| extent(None))?;
                }
            }
        }
        output.push(BottomPlan {
            identity,
            source: ordinal,
            selected,
            bytes,
        });
    }
    sort(&mut ranges, growth, work)?;
    Ok((output, ranges))
}

pub(super) fn copy_bottoms<E>(
    sources: &[ArrayRef],
    plans: &[BottomPlan],
    growth: &mut Growth<'_, E>,
    work: &mut Work<'_, E>,
) -> Result<Vec<ArrayRef>, ValueFailure<E>> {
    let mut output = Vec::new();
    reserve(&mut output, plans.len(), growth)?;
    for plan in plans {
        let (_, values) = arrow_raw::source_dictionary(&sources[plan.source])?;
        let layout = ByteLayout::from_data_type(values.data_type())
            .ok_or(ValueError::Invariant(ValueViolation::Layout))?;
        let mut builder = ValueBuilder::new(layout);
        builder.reserve_planned_observed(plan.selected.len(), plan.bytes, 0, growth, work)?;
        for &key in &plan.selected {
            builder
                .append_array_value(values.as_ref(), key, growth, work)
                .map_err(|failure| match failure {
                    WriteFailure::Failure(cause) => cause,
                    WriteFailure::Full => {
                        ValueFailure::Value(ValueError::Representation(layout.representation(
                            RepresentationBoundary::SingleOutput,
                            u64::try_from(plan.bytes).ok(),
                            Some(if layout == ByteLayout::Utf8 {
                                i32::MAX as u64
                            } else {
                                i64::MAX as u64
                            }),
                            None,
                        )))
                    }
                })?;
        }
        output.push(builder.finish_observed(growth, work)?.array);
    }
    Ok(output)
}

pub(super) fn compact_leaf<E>(
    source: &ArrayRef,
    copied: Option<(&[BottomPlan], &[ArrayRef])>,
    growth: &mut Growth<'_, E>,
    work: &mut Work<'_, E>,
) -> Result<ArrayRef, ValueFailure<E>> {
    let (keys, values) = arrow_raw::source_dictionary(source)?;
    let bottom = if let Some((plans, bottoms)) = copied {
        let index = plans
            .binary_search_by_key(&values_identity(values), |bottom| bottom.identity)
            .map_err(|_| ValueError::Invariant(ValueViolation::Structure))?;
        Some((&plans[index], &bottoms[index]))
    } else {
        None
    };
    let mut output = Vec::new();
    reserve(&mut output, keys.len(), growth)?;
    let mut validity = Vec::new();
    if keys.null_count() != 0 {
        reserve(&mut validity, keys.len().div_ceil(8), growth)?;
    }
    for (row, key) in keys.iter().enumerate() {
        work(1).map_err(ValueFailure::Caller)?;
        if keys.null_count() != 0 && row.is_multiple_of(8) {
            validity.push(0u8);
        }
        output.push(if let Some(key) = key {
            if !validity.is_empty() {
                validity[row / 8] |= 1 << (row % 8);
            }
            if let Some((plan, _)) = bottom {
                let ordinal = plan
                    .selected
                    .binary_search(&key_at(key, values)?)
                    .map_err(|_| ValueError::Invariant(ValueViolation::Bounds))?;
                i32::try_from(ordinal).map_err(|_| extent(None))?
            } else {
                key
            }
        } else {
            0
        });
    }
    let valid = if validity.is_empty() {
        None
    } else {
        let bits = BooleanBuffer::new(Buffer::from_vec(validity), 0, keys.len());
        // SAFETY: every validity bit came from the original keys.
        Some(unsafe { NullBuffer::new_unchecked(bits, keys.null_count()) })
    };
    growth(arc_layout(Layout::new::<DictionaryArray<Int32Type>>()).map_err(|_| extent(None))?)
        .map_err(ValueFailure::Caller)?;
    let keys = Int32Array::new(output.into(), valid);
    // SAFETY: the source dictionary was built by a checked constructor, so its
    // keys address `values`. A key kept as it is still addresses that array. A
    // remapped key is a position in `selected`, and `copy_bottoms` appended one
    // value for each entry. A NULL slot holds key 0 and is never followed.
    Ok(Arc::new(unsafe {
        DictionaryArray::new_unchecked(
            keys,
            Arc::clone(bottom.map_or(values, |(_, bottom)| bottom)),
        )
    }))
}
