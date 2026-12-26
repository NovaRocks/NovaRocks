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

use allocator_api2::vec::Vec as HostVec;

use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::{
    KernelFailure,
    authoring::row::{RowFailure, RowWork},
    kernel_input::EvaluationCheckpoints,
    selected_copy::ExtendSegment,
};
use novarocks_scalar_types::{ValueKind, ValueLogicalType, ValueTypeRef};
use std::cmp::Ordering;

pub fn scratch<T>(
    capacity: usize,
    allocator: &HostAggregateAllocator,
) -> Result<HostVec<T, HostAggregateAllocator>, KernelFailure> {
    let mut values = HostVec::new_in(allocator.clone());
    values.try_reserve_exact(capacity).map_err(|_| {
        allocator
            .take_recorded_failure()
            .unwrap_or(KernelFailure::ResourceExhausted)
    })?;
    Ok(values)
}

pub fn is_orderable_type<E>(
    ty: &ValueTypeRef,
    observe: &mut impl FnMut() -> Result<(), E>,
) -> Result<bool, E> {
    observe()?;
    match ty.kind() {
        ValueKind::Map { .. }
        | ValueKind::Nominal(
            ValueLogicalType::Json
            | ValueLogicalType::Variant
            | ValueLogicalType::HyperLogLog
            | ValueLogicalType::QDigestBigint
            | ValueLogicalType::QDigestReal
            | ValueLogicalType::QDigestDouble
            | ValueLogicalType::TDigest
            | ValueLogicalType::SetDigest
            | ValueLogicalType::JsonPath,
        ) => Ok(false),
        ValueKind::List(item) => is_orderable_type(item, observe),
        ValueKind::Struct(fields) => {
            for field in fields {
                if !is_orderable_type(field.value_type(), observe)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        _ => Ok(true),
    }
}

pub fn append_segment(
    segments: &mut HostVec<ExtendSegment, HostAggregateAllocator>,
    start: usize,
    len: usize,
    nulls: usize,
    allocator: &HostAggregateAllocator,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    if len == 0 && nulls == 0 {
        return Ok(());
    }
    if let Some(previous) = segments.last_mut() {
        if len == 0 {
            previous.nulls = previous
                .nulls
                .checked_add(nulls)
                .ok_or(KernelFailure::ResourceExhausted)?;
            return Ok(());
        }
        if previous.nulls == 0 && previous.start + previous.len == start {
            previous.len += len;
            previous.nulls = nulls;
            return Ok(());
        }
    }
    if segments.len() == segments.capacity() {
        work.flush()?;
        segments.try_reserve(1).map_err(|_| {
            allocator
                .take_recorded_failure()
                .unwrap_or(KernelFailure::ResourceExhausted)
        })?;
    }
    segments.push(ExtendSegment {
        source: 0,
        start,
        len,
        repeats: 1,
        nulls,
    });
    Ok(())
}

pub fn stable_positions(
    positions: &mut [usize],
    temporary: &mut [usize],
    work: &mut EvaluationCheckpoints<'_>,
    compare: impl FnMut(usize, usize, &mut EvaluationCheckpoints<'_>) -> Result<Ordering, KernelFailure>,
) -> Result<(), KernelFailure> {
    merge_positions(positions, temporary, work, |work| work.step(), compare)
}

impl RowWork<'_> {
    /// Stable merge of one ordered run. The caller selects the run boundaries
    /// for comparisons with unordered keys. Errors abort the current merge.
    pub fn stable_positions(
        &self,
        positions: &mut [usize],
        mut compare: impl FnMut(usize, usize) -> Result<Ordering, RowFailure>,
    ) -> Result<(), RowFailure> {
        self.with_scratch(
            positions.len(),
            |_| 0,
            |temporary| {
                merge_positions(
                    positions,
                    temporary,
                    &mut (),
                    |_| Ok(self.charge(1)?),
                    |left, right, _| compare(left, right),
                )
            },
        )
    }
}

fn merge_positions<W, E>(
    positions: &mut [usize],
    temporary: &mut [usize],
    work: &mut W,
    mut step: impl FnMut(&mut W) -> Result<(), E>,
    mut compare: impl FnMut(usize, usize, &mut W) -> Result<Ordering, E>,
) -> Result<(), E> {
    let mut width = 1usize;
    let mut primary_source = true;
    while width < positions.len() {
        let (source, target) = if primary_source {
            (&*positions, &mut *temporary)
        } else {
            (&*temporary, &mut *positions)
        };
        let mut start = 0;
        while start < source.len() {
            let middle = start.saturating_add(width).min(source.len());
            let end = middle.saturating_add(width).min(source.len());
            let (mut left, mut right) = (start, middle);
            for position in &mut target[start..end] {
                step(work)?;
                if left < middle
                    && (right == end
                        || compare(source[left], source[right], work)? != Ordering::Greater)
                {
                    *position = source[left];
                    left += 1;
                } else {
                    *position = source[right];
                    right += 1;
                }
            }
            start = end;
        }
        width = width.saturating_mul(2);
        primary_source = !primary_source;
    }
    if !primary_source {
        for (target, source) in positions.iter_mut().zip(temporary) {
            step(work)?;
            *target = *source;
        }
    }
    Ok(())
}
