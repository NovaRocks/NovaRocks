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
    KernelFailure, WindowProgress, WindowWork,
    authoring::row::{RowFailure, RowWork},
    kernel_input::EvaluationCheckpoints,
    selected_copy::ExtendSegment,
};
use novarocks_scalar_types::ValueTypeRef;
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
    novarocks_scalar_types::is_orderable_observed(ty, |_| observe())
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
    let mut unlimited = |n| n;
    let result = PositionMerge::default().merge(
        positions,
        temporary,
        &mut WindowWork::new(&mut unlimited),
        work,
        &mut step,
        &mut compare,
    )?;
    debug_assert!(matches!(result, WindowProgress::Complete(())));
    Ok(())
}

/// Bottom-up stable merge cursor. Keep both buffers (in the same order)
/// across calls. A visit writes one position, including the final copy back.
#[derive(Debug)]
pub struct PositionMerge {
    width: usize,
    primary_source: bool,
    middle: usize,
    end: usize,
    left: usize,
    right: usize,
    write: usize,
}

impl Default for PositionMerge {
    fn default() -> Self {
        Self {
            width: 1,
            primary_source: true,
            middle: 0,
            end: 0,
            left: 0,
            right: 0,
            write: 0,
        }
    }
}

impl PositionMerge {
    pub fn advance(
        &mut self,
        positions: &mut [usize],
        temporary: &mut [usize],
        visits: &mut WindowWork<'_>,
        work: &mut EvaluationCheckpoints<'_>,
        compare: impl FnMut(
            usize,
            usize,
            &mut EvaluationCheckpoints<'_>,
        ) -> Result<Ordering, KernelFailure>,
    ) -> Result<WindowProgress<()>, KernelFailure> {
        self.merge(positions, temporary, visits, work, |w| w.step(), compare)
    }

    fn merge<W, E>(
        &mut self,
        positions: &mut [usize],
        temporary: &mut [usize],
        visits: &mut WindowWork<'_>,
        work: &mut W,
        mut step: impl FnMut(&mut W) -> Result<(), E>,
        mut compare: impl FnMut(usize, usize, &mut W) -> Result<Ordering, E>,
    ) -> Result<WindowProgress<()>, E> {
        let len = positions.len();
        while self.width < len {
            let (source, target) = if self.primary_source {
                (&*positions, &mut *temporary)
            } else {
                (&*temporary, &mut *positions)
            };
            while self.write < len {
                if !visits.visit() {
                    return Ok(WindowProgress::Pending);
                }
                if self.write == self.end {
                    self.middle = self.write.saturating_add(self.width).min(len);
                    self.end = self.middle.saturating_add(self.width).min(len);
                    self.left = self.write;
                    self.right = self.middle;
                }
                step(work)?;
                let index = if self.left < self.middle
                    && (self.right == self.end
                        || compare(source[self.left], source[self.right], work)?
                            != Ordering::Greater)
                {
                    &mut self.left
                } else {
                    &mut self.right
                };
                target[self.write] = source[*index];
                *index += 1;
                self.write += 1;
            }
            self.width = self.width.saturating_mul(2);
            self.primary_source = !self.primary_source;
            self.write = 0;
            self.end = 0;
        }
        if !self.primary_source {
            while self.write < len {
                if !visits.visit() {
                    return Ok(WindowProgress::Pending);
                }
                step(work)?;
                positions[self.write] = temporary[self.write];
                self.write += 1;
            }
        }
        Ok(WindowProgress::Complete(()))
    }
}

#[cfg(test)]
mod tests;
