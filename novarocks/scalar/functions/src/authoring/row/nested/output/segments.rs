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

//! Compact, call-local array extensions. The parent writes the real offsets
//! and validity as rows commit. Only the child payload waits for publication.

use std::ops::Range;

use super::super::ArrayView;
use super::{
    Array, Binding, Column, Context, DataType, EXHAUSTED, Element, KernelFailure, Layout,
    NestedValue, NestedWriter, Publication, ResultSlot, RowFailure, RowWork, check_span, child,
    internal, invalid, series::Series,
};
use crate::selected_copy::{ExtendSegment, array_from_segments, preflight_null_extent};
use arrow_array::ArrayRef;
use std::sync::Arc;

#[derive(Default)]
pub(super) struct Segments {
    sources: Vec<ArrayRef>,
    spans: Vec<ExtendSegment>,
    series: Vec<Series>,
    pub(super) total: usize,
    mark: Mark,
}

#[derive(Default)]
struct Mark {
    sources: usize,
    spans: usize,
    series: usize,
    total: usize,
}

fn push<T>(values: &mut Vec<T>, value: T, ctx: Context<'_, '_>) -> Result<(), KernelFailure> {
    ctx.work.charge(1)?;
    if values.len() == values.capacity() {
        let target = values.len().checked_mul(2).ok_or(EXHAUSTED)?.max(1);
        ctx.work.checkpoints.borrow_mut().flush()?;
        ctx.charge
            .grow(Layout::array::<T>(target).map_err(|_| EXHAUSTED)?)?;
        values
            .try_reserve_exact(target - values.len())
            .map_err(|_| EXHAUSTED)?;
        ctx.work.checkpoints.borrow_mut().flush()?;
    }
    values.push(value);
    Ok(())
}

impl Segments {
    pub(super) fn begin(&mut self) {
        self.mark = Mark {
            sources: self.sources.len(),
            spans: self.spans.len(),
            series: self.series.len(),
            total: self.total,
        };
    }

    pub(super) fn rollback(&mut self, work: &RowWork<'_>) -> Result<(), KernelFailure> {
        self.total = self.mark.total;
        self.spans.truncate(self.mark.spans);
        self.series.truncate(self.mark.series);
        while self.sources.len() > self.mark.sources {
            work.charge(1)?;
            self.sources.pop();
        }
        Ok(())
    }

    fn source(&mut self, source: &ArrayRef, ctx: Context<'_, '_>) -> Result<usize, KernelFailure> {
        for (index, known) in self.sources.iter().enumerate() {
            ctx.work.charge(1)?;
            if Arc::ptr_eq(known, source) {
                return Ok(index);
            }
        }
        let index = self.sources.len();
        push(&mut self.sources, Arc::clone(source), ctx)?;
        Ok(index)
    }

    fn append(&mut self, span: ExtendSegment, ctx: Context<'_, '_>) -> Result<(), KernelFailure> {
        if !self.series.is_empty() {
            return Err(invalid(
                "generated and copied arrays require separate writers",
            ));
        }
        // The last committed range is immutable even if the next row starts
        // at precisely its end. A rollback may truncate, never repair, it.
        if let Some(last) = self.spans[self.mark.spans..].last_mut()
            && span.repeats == 1
            && last.repeats == 1
        {
            if last.len == 0 && span.len == 0 {
                last.nulls = last.nulls.checked_add(span.nulls).ok_or(EXHAUSTED)?;
                return Ok(());
            }
            if last.nulls == 0
                && span.nulls == 0
                && last.source == span.source
                && last.start.checked_add(last.len) == Some(span.start)
            {
                last.len = last.len.checked_add(span.len).ok_or(EXHAUSTED)?;
                return Ok(());
            }
        }
        push(&mut self.spans, span, ctx)
    }

    pub(super) fn generate(
        &mut self,
        series: Series,
        ctx: Context<'_, '_>,
    ) -> Result<(), KernelFailure> {
        if !self.spans.is_empty() {
            return Err(invalid(
                "generated and copied arrays require separate writers",
            ));
        }
        push(&mut self.series, series, ctx)
    }

    pub(super) fn publish(
        self,
        mut column: Column,
        binding: Binding<'_>,
        out: &mut Publication<'_, '_>,
    ) -> Result<ArrayRef, KernelFailure> {
        let work = out.ctx.work;
        if !self.sources.is_empty() {
            let result = array_from_segments(
                &self.sources,
                &self.spans,
                self.total,
                work.host,
                &mut work.checkpoints.borrow_mut(),
            )?;
            if result.len() != self.total {
                return Err(internal("array extension differs from committed offsets"));
            }
            return Ok(result);
        }
        if self.series.is_empty() {
            // Pure padding retains no borrowed source, even transiently.
            preflight_null_extent(
                binding.data_type(),
                self.total,
                &mut work.checkpoints.borrow_mut(),
            )
            .map_err(|error| error.into_kernel())?;
            for _ in 0..self.total {
                column.null(binding, false, out.ctx)?;
            }
        } else {
            super::series::expand(&self.series, self.total, &mut column, binding, out.ctx)?;
        }
        column.publish(binding, out)
    }
}

impl<T: Element> NestedWriter<'_, '_, Array<T>> {
    pub(super) fn defer(
        &mut self,
        length: usize,
        add: impl FnOnce(&mut Segments, Context<'_, '_>) -> Result<(), KernelFailure>,
    ) -> ResultSlot {
        self.guarded(|slot| {
            slot.ctx.work.charge(1)?;
            if length == 0 {
                return Ok(());
            }
            if slot.conversion
                || !matches!(
                    slot.binding.data_type(),
                    DataType::List(_) | DataType::LargeList(_)
                )
            {
                return Err(invalid("deferred output requires an ordinary variable array").into());
            }
            if slot.column.children[0].len() != 0 {
                return Err(invalid("array output mixes immediate and deferred elements").into());
            }
            check_span(slot.binding.data_type(), slot.column.child_len(), length)?;
            if slot.column.deferred.is_none() {
                slot.ctx.charge.grow(Layout::new::<Segments>())?;
            }
            let plan = slot.column.deferred.get_or_insert_with(Box::default);
            add(plan, slot.ctx)?;
            plan.total = plan.total.checked_add(length).ok_or(EXHAUSTED)?;
            slot.count += length;
            Ok(())
        })
    }

    fn copy_span(&mut self, value: NestedValue<'_, '_>, len: usize, repeats: usize) -> ResultSlot {
        let target = child(self.binding, 0)?;
        self.column.children[0].check_source(
            target,
            value,
            self.ctx,
            super::super::copy::CopyRule::Exact,
        )?;
        if repeats == 0 {
            return Ok(());
        }
        if !target.value_type().nullable() {
            if value.is_null() {
                return Err(invalid("required output slot cannot be NULL").into());
            }
            if value.binding().value_type().nullable() {
                for i in 1..len {
                    if value
                        .column
                        .at(value.children, value.position + i, value.work)?
                        .is_null()
                    {
                        return Err(invalid("required output slot cannot be NULL").into());
                    }
                }
            }
        }
        if len == 1 && value.is_null() {
            return self.nulls(repeats);
        }
        let length = len.checked_mul(repeats).ok_or(EXHAUSTED)?;
        self.defer(length, |plan, ctx| {
            let source = plan.source(value.column.array, ctx)?;
            plan.append(
                ExtendSegment {
                    source,
                    start: value.position,
                    len,
                    repeats,
                    nulls: 0,
                },
                ctx,
            )
        })
    }

    /// Append a contiguous, zero-based range from an actual selected array.
    pub fn span<S: Element>(
        &mut self,
        array: &ArrayView<'_, '_, S>,
        range: Range<usize>,
    ) -> ResultSlot {
        if range.start > range.end || range.end > array.len() {
            return Err(RowFailure::Call(invalid("array span exceeds its source")));
        }
        if range.is_empty() {
            return Ok(());
        }
        let value = array.value.child(0, array.range.start + range.start)?;
        self.copy_span(value, range.len(), 1)
    }

    /// Append one selected value zero or more times without expanding it.
    pub fn repeat(&mut self, value: NestedValue<'_, '_>, count: usize) -> ResultSlot {
        self.copy_span(value, 1, count)
    }

    /// Append NULL padding. No source backing is retained for these slots.
    pub fn nulls(&mut self, count: usize) -> ResultSlot {
        if count != 0 && !child(self.binding, 0)?.value_type().nullable() {
            return Err(invalid("required output slot cannot be NULL").into());
        }
        self.defer(count, |plan, ctx| {
            plan.append(
                ExtendSegment {
                    source: 0,
                    start: 0,
                    len: 0,
                    repeats: 1,
                    nulls: count,
                },
                ctx,
            )
        })
    }
}
