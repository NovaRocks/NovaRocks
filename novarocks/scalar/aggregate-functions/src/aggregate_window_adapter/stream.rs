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

//! The selected Single kernel owns arithmetic and errors. A stream retains
//! only the running state, the last checked output and the next contribution.

use super::{
    FrameChange, FrameState, InlineAggregateWindowKernel, PreparedAggregateWindow, reusable_rows,
};
use novarocks_functions::kernel_control::internal;
use novarocks_functions::opaque_memory::{OpaqueReservation, OpaqueRetainedCharge};
use novarocks_functions::*;
use novarocks_scalar_types::WindowBound;
use std::sync::Arc;

pub(crate) fn reserve_body<T>(
    host: Arc<dyn AggregateStateAllocator>,
) -> Result<OpaqueReservation, KernelFailure> {
    OpaqueRetainedCharge::try_new(host)?.reserve_operation(size_of::<T>())
}

/// Each update borrows exactly the addressed position, including the caller's
/// original CV. Distinct compact columns may have different physical origins.
pub(crate) fn with_update<K: PreparedAggregateKernel, T>(
    kernel: &K,
    input: &dyn WindowInputView,
    position: usize,
    control: &dyn KernelEvaluationControl,
    update: impl FnOnce(&K::PreparedUpdateBatch<'_>) -> Result<T, KernelFailure>,
) -> Result<T, KernelFailure> {
    let arg = |index| {
        let segment = input.segment(WindowArgument::Logical(index), position)?;
        let (array, index) = segment.value(position)?;
        Ok::<_, KernelFailure>(match segment.argument {
            EvaluatedArgument::Column(_) | EvaluatedArgument::SelectedColumn(_) => {
                (EvaluatedArgument::Column(array), Some((array.len(), index)))
            }
            scalar => (scalar, None),
        })
    };
    let (first, first_row) = arg(0)?;
    let mut args = [first; 2];
    let count = kernel.contract().logical_argument_types().len();
    let mut address = first_row;
    let (a, b);
    match count {
        1 => (),
        2 => {
            let (second, second_row) = arg(1)?;
            args[1] = second;
            if let (Some(left), Some(right)) = (first_row, second_row)
                && left != right
            {
                a = first.array().slice(left.1, 1);
                b = second.array().slice(right.1, 1);
                args = [EvaluatedArgument::Column(&a), EvaluatedArgument::Column(&b)];
                address = None;
            } else {
                address = first_row.or(second_row);
            }
        }
        _ => return Err(internal("unexpected inline window argument count")),
    }
    let row;
    let selected = if let Some((len, index)) = address {
        row = [index];
        Selection::try_sparse(len, &row)
            .map_err(|_| internal("window update outside retained segment"))?
    } else {
        Selection::all(1)
    };
    let batch = SelectedAggregateUpdateInput::try_new(
        kernel.contract(),
        selected,
        &args[..count],
        &[],
        control,
    )?;
    update(&kernel.prepare_update(batch, control)?)
}

/// An extending prefix has consumed every position before its end. A sliding
/// frame may still need all its values to retract or rebuild on the next row.
#[derive(Clone, Copy)]
pub(crate) enum Retention {
    Partition,
    Prefix,
    Sliding,
}
impl Retention {
    pub(crate) fn new(contract: &WindowCallContract, class: WindowClass) -> Self {
        if class == WindowClass::Partition {
            Self::Partition
        } else if contract
            .options()
            .frame()
            .is_none_or(|f| f.start == WindowBound::UnboundedPreceding)
        {
            Self::Prefix
        } else {
            Self::Sliding
        }
    }

    pub(crate) fn history(self, frame: WindowFrameRows) -> WindowHistory {
        let raw = frame.raw();
        let from = match self {
            Self::Partition => 0,
            Self::Prefix => raw.end,
            Self::Sliding => raw.start,
        };
        WindowHistory {
            from: Some(from),
            selected: None,
        }
    }
}

pub(crate) struct Fold<A> {
    state: A,
    cursor: WindowFoldCursor,
    finalization: WindowFinalization,
    retention: Retention,
    history: WindowHistory,
    _body: OpaqueReservation,
}
impl<A: WindowAccumulator + Send + 'static> Fold<A> {
    pub(crate) fn boxed(
        state: A,
        kernel: &dyn PreparedWindowKernel,
        class: WindowClass,
        host: Arc<dyn AggregateStateAllocator>,
    ) -> Result<Box<dyn WindowRowCursor>, KernelFailure> {
        let body = reserve_body::<Self>(host)?;
        Ok(Box::new(Self {
            state,
            cursor: WindowFoldCursor::default(),
            finalization: kernel.finalization(),
            retention: Retention::new(kernel.contract(), class),
            history: WindowHistory::default(),
            _body: body,
        }))
    }
}
impl<A: WindowAccumulator + Send> WindowRowCursor for Fold<A> {
    fn advance(
        &mut self,
        input: &dyn WindowInputView,
        row: WindowRow,
        work: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<WindowRowResult>, WindowEvaluationFailure> {
        let progress = self.cursor.advance(
            &mut self.state,
            self.finalization,
            input,
            row,
            work,
            control,
        )?;
        if let WindowProgress::Complete(value) = &progress {
            self.history = self.retention.history(row.frame);
            if let WindowRowResult::Source { position, .. } = value {
                self.history.selected = Some(*position);
            }
        }
        Ok(progress)
    }
    fn history(&self, _: WindowArgument) -> WindowHistory {
        self.history
    }
}

struct Inline<K: InlineAggregateWindowKernel> {
    kernel: Arc<K>,
    state: K::State,
}
impl<K: InlineAggregateWindowKernel> WindowAccumulator for Inline<K> {
    fn reset(
        &mut self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), WindowEvaluationFailure> {
        self.state = self.kernel.create_state(control)?;
        Ok(())
    }
    fn add(
        &mut self,
        input: &dyn WindowInputView,
        position: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), WindowEvaluationFailure> {
        with_update(self.kernel.as_ref(), input, position, control, |update| {
            self.kernel.update_row(&mut self.state, update, 0, control)
        })?;
        Ok(())
    }
    fn finish(
        &mut self,
        _: &dyn WindowInputView,
        _: WindowRow,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowRowResult, WindowEvaluationFailure> {
        Ok(WindowRowResult::Value(
            self.kernel
                .build_final(std::iter::once(&self.state), control)?,
        ))
    }
}

pub(super) fn start<K: InlineAggregateWindowKernel>(
    prepared: &PreparedAggregateWindow<K>,
    class: WindowClass,
    host: Arc<dyn AggregateStateAllocator>,
    control: &dyn KernelEvaluationControl,
) -> Result<Box<dyn WindowRowCursor>, WindowEvaluationFailure> {
    let kernel = Arc::clone(&prepared.aggregate);
    let state = kernel.create_state(control)?;
    if !kernel.supports_window_distinct() {
        return Ok(Fold::boxed(
            Inline { kernel, state },
            prepared,
            class,
            host,
        )?);
    }
    Ok(Box::new(NumericCursor {
        frames: NumericFrames::new(prepared, state, Some(host.clone()))?,
        retention: Retention::new(&prepared.contract, class),
        last: None,
        _body: reserve_body::<NumericCursor<K>>(host)?,
    }))
}

// Two ranges each for restoring the old exclusion, moving either edge
// outwards or inwards and applying the new exclusion.
struct Delta {
    changes: [(FrameChange, WindowRowRange); 8],
    count: usize,
    current: usize,
    first: bool,
    clearing: bool,
    started_range: bool,
    rebuilt_exclusion: bool,
    exclusion: usize,
    reset_at: Option<usize>,
}

impl Delta {
    fn empty() -> Self {
        Self {
            changes: [(FrameChange::Add, WindowRowRange { start: 0, end: 0 }); 8],
            count: 0,
            current: 0,
            first: true,
            clearing: false,
            started_range: false,
            rebuilt_exclusion: false,
            exclusion: 0,
            reset_at: None,
        }
    }
    fn push(&mut self, change: FrameChange, range: WindowRowRange) {
        if range.start < range.end {
            self.changes[self.count] = (change, range);
            self.count += 1;
        }
    }
    fn edges(&mut self, change: FrameChange, raw: WindowRowRange, keep: WindowRowRange) {
        self.push(
            change,
            WindowRowRange {
                start: raw.start,
                end: keep.start,
            },
        );
        self.push(
            change,
            WindowRowRange {
                start: keep.end,
                end: raw.end,
            },
        );
    }

    fn rebuild(&mut self, next: WindowFrameRows, remove_hole: bool) {
        self.reset_at = Some(self.count);
        if remove_hole {
            self.push(FrameChange::Add, next.raw());
            self.exclude(next);
        } else {
            self.rebuilt_exclusion = next.has_exclusion();
            for range in next.segments() {
                self.push(FrameChange::Add, range);
            }
        }
    }
    fn exclude(&mut self, next: WindowFrameRows) {
        self.exclusion = self.count;
        for range in next.excluded() {
            self.push(FrameChange::Remove, range);
        }
    }

    fn schedule(
        old: Option<WindowFrameRows>,
        next: WindowFrameRows,
        retract: bool,
        distinct: bool,
    ) -> Self {
        let mut delta = Self::empty();
        let inverse = retract && !distinct;
        if let Some(old) = old {
            if inverse {
                for range in old.excluded() {
                    delta.push(FrameChange::Add, range);
                }
            }
            if (inverse || (!old.has_exclusion() && !next.has_exclusion()))
                && let Some(keep) = reusable_rows(old, next, retract)
                && (!distinct || old.raw() == keep)
            {
                delta.edges(FrameChange::Remove, old.raw(), keep);
                delta.edges(FrameChange::Add, next.raw(), keep);
                delta.exclude(next);
                return delta;
            }
        }
        delta.rebuild(next, inverse);
        delta
    }
    fn visit(&mut self, work: &mut WindowWork<'_>) -> bool {
        std::mem::take(&mut self.first) || work.visit()
    }
}

struct Seen {
    key: novarocks_value_arrays::hash_eq::PreparedKeyOperations,
    keys: crate::aggregate_window_distinct::Distinct,
}

impl Seen {
    fn accept(
        &mut self,
        input: &dyn WindowInputView,
        position: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<bool, KernelFailure> {
        use crate::aggregate_window_distinct::{Change, Contribution};
        use novarocks_functions::kernel_input::logical_is_null;
        let (array, index) = input.value(WindowArgument::Logical(0), position)?;
        super::observed(control, |checks, _| {
            if logical_is_null(array.as_ref(), index, 1, checks)? {
                return Ok(false);
            }
            let contribution = self.keys.update(
                std::slice::from_ref(&self.key),
                |_| Ok((array, index)),
                Change::Add,
                checks,
            )?;
            Ok(contribution != Contribution::Repeated)
        })
    }
}

// Design: ADR-0443 (docs/adr/ADR-0443-keep-numeric-aggregate-order-and-result-types.md)
// The closed partition and the resumable stream use the same transitions.
// A DISTINCT frame owns its first occurrences, never a retractable subtotal.
pub(super) struct NumericFrames<K: InlineAggregateWindowKernel> {
    kernel: Arc<K>,
    state: FrameState<K::State>,
    seen: Option<Seen>,
    last: Option<WindowFrameRows>,
    pending: Option<Delta>,
}
impl<K: InlineAggregateWindowKernel> NumericFrames<K> {
    pub(super) fn new(
        prepared: &PreparedAggregateWindow<K>,
        value: K::State,
        host: Option<Arc<dyn AggregateStateAllocator>>,
    ) -> Result<Self, KernelFailure> {
        let seen = if let Some(key) = &prepared.key {
            let host = host.ok_or_else(|| {
                novarocks_functions::kernel_control::invalid(
                    "DISTINCT numeric window requires a host allocator",
                )
            })?;
            Some(Seen {
                key: key.clone(),
                keys: crate::aggregate_window_distinct::Distinct::new(
                    novarocks_functions::aggregate_host_allocator::HostAggregateAllocator::try_new(
                        host,
                    )?,
                ),
            })
        } else {
            None
        };
        Ok(Self {
            kernel: prepared.aggregate.clone(),
            state: FrameState { value, non_null: 0 },
            seen,
            last: None,
            pending: None,
        })
    }

    pub(super) fn advance_frame(
        &mut self,
        input: &dyn WindowInputView,
        next: WindowFrameRows,
        work: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<()>, KernelFailure> {
        control.checkpoint(0)?;
        let mut delta = self.pending.take().unwrap_or_else(|| {
            Delta::schedule(
                self.last,
                next,
                self.kernel.can_retract(),
                self.seen.is_some(),
            )
        });
        loop {
            if delta.reset_at == Some(delta.current) {
                delta.reset_at = None;
                self.state.value = self.kernel.create_state(control)?;
                self.state.non_null = 0;
                if let Some(seen) = &mut self.seen {
                    seen.keys.begin_clear();
                    delta.clearing = true;
                }
            }
            if delta.clearing
                && let Some(seen) = &mut self.seen
            {
                loop {
                    if !delta.visit(work) {
                        self.pending = Some(delta);
                        return Ok(WindowProgress::Pending);
                    }
                    control.checkpoint(1)?;
                    if seen.keys.clear_step() {
                        break;
                    }
                }
                delta.clearing = false;
            }
            if delta.current == delta.count {
                break;
            }
            let (change, range) = delta.changes[delta.current];
            if !delta.started_range
                && matches!(change, FrameChange::Remove)
                && !self.kernel.can_remove(&self.state.value)
            {
                // The old subtotal was non-finite. Failure to remove an
                // exclusion must rebuild just the surviving segments.
                let retry_hole = delta.current < delta.exclusion;
                delta = Delta::empty();
                delta.first = false;
                delta.rebuild(next, retry_hole);
                continue;
            }
            if !delta.visit(work) {
                self.pending = Some(delta);
                return Ok(WindowProgress::Pending);
            }
            delta.started_range = true;
            let p = range.start;
            work.with_contribution(p, || {
                if let Some(seen) = &mut self.seen
                    && !seen.accept(input, p, control)?
                {
                    return Ok(());
                }
                with_update(self.kernel.as_ref(), input, p, control, |update| {
                    self.kernel
                        .change_frame_row(&mut self.state, update, 0, change, control)
                })
            })?;
            delta.changes[delta.current].1.start += 1;
            if p + 1 == range.end {
                delta.current += 1;
                delta.started_range = false;
            }
        }
        // A rebuild over the surviving segments never installed a removable
        // hole. The next row cannot restore one, even if the new sum is finite.
        self.last = (!delta.rebuilt_exclusion).then_some(next);
        Ok(WindowProgress::Complete(()))
    }
    pub(super) fn snapshot(&self) -> Result<K::State, KernelFailure> {
        self.kernel.copy_state(&self.state.value)
    }
}

struct NumericCursor<K: InlineAggregateWindowKernel> {
    frames: NumericFrames<K>,
    retention: Retention,
    last: Option<(WindowRow, WindowRowResult)>,
    _body: OpaqueReservation,
}

impl<K: InlineAggregateWindowKernel> WindowRowCursor for NumericCursor<K> {
    fn advance(
        &mut self,
        input: &dyn WindowInputView,
        row: WindowRow,
        work: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<WindowRowResult>, WindowEvaluationFailure> {
        control.checkpoint(0)?;
        if self.frames.pending.is_none()
            && let Some((old, value)) = &mut self.last
            && (old.position == row.position
                || (!row.frame.has_exclusion() && old.frame == row.frame))
        {
            *old = row;
            return Ok(WindowProgress::Complete(value.clone()));
        }
        if let WindowProgress::Pending =
            self.frames.advance_frame(input, row.frame, work, control)?
        {
            return Ok(WindowProgress::Pending);
        }
        let output = self
            .frames
            .kernel
            .build_final(std::iter::once(&self.frames.state.value), control)?;
        let value = WindowRowResult::Value(output);
        self.last = Some((row, value.clone()));
        Ok(WindowProgress::Complete(value))
    }

    fn history(&self, _: WindowArgument) -> WindowHistory {
        self.last
            .as_ref()
            .map_or_else(WindowHistory::default, |(row, _)| {
                self.retention.history(row.frame)
            })
    }
}

#[cfg(test)]
pub(crate) mod tests;
