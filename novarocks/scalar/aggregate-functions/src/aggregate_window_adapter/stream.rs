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
    if !kernel.can_retract() {
        return Ok(Fold::boxed(
            Inline { kernel, state },
            prepared,
            class,
            host,
        )?);
    }
    let body = reserve_body::<Exact<K>>(host)?;
    Ok(Box::new(Exact {
        kernel,
        state: FrameState {
            value: state,
            non_null: 0,
        },
        retention: Retention::new(&prepared.contract, class),
        last: None,
        delta: None,
        _body: body,
    }))
}

/// Each move has at most two ranges per phase: restore exclusions, leave
/// the old interval, enter the new interval, then apply its exclusions.
struct Delta {
    changes: [(FrameChange, WindowRowRange); 8],
    count: usize,
    current: usize,
    first: bool,
}

impl Delta {
    fn empty() -> Self {
        Self {
            changes: [(FrameChange::Add, WindowRowRange { start: 0, end: 0 }); 8],
            count: 0,
            current: 0,
            first: true,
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
    fn between(old: WindowFrameRows, next: WindowFrameRows) -> Option<Self> {
        let keep = reusable_rows(old, next, true)?;
        let mut delta = Self::empty();
        for range in old.excluded() {
            delta.push(FrameChange::Add, range);
        }
        delta.edges(FrameChange::Remove, old.raw(), keep);
        delta.edges(FrameChange::Add, next.raw(), keep);
        for range in next.excluded() {
            delta.push(FrameChange::Remove, range);
        }
        if old.has_exclusion() || next.has_exclusion() {
            let rebuild = next.segments().map(|r| r.end - r.start).sum::<usize>();
            let cost = delta.changes[..delta.count]
                .iter()
                .fold(0usize, |cost, (_, r)| cost.saturating_add(r.end - r.start));
            if cost > rebuild {
                return None;
            }
        }
        Some(delta)
    }
}

struct Exact<K: InlineAggregateWindowKernel> {
    kernel: Arc<K>,
    state: FrameState<K::State>,
    retention: Retention,
    last: Option<(WindowRow, WindowRowResult)>,
    delta: Option<Delta>,
    _body: OpaqueReservation,
}
impl<K: InlineAggregateWindowKernel> WindowRowCursor for Exact<K> {
    fn advance(
        &mut self,
        input: &dyn WindowInputView,
        row: WindowRow,
        work: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<WindowRowResult>, WindowEvaluationFailure> {
        control.checkpoint(0)?;
        if self.delta.is_none() {
            if let Some((old, value)) = self.last.as_mut()
                && (old.position == row.position || old.frame == row.frame)
            {
                *old = row;
                return Ok(WindowProgress::Complete(value.clone()));
            }
            let delta = self
                .last
                .take()
                .and_then(|(old, _)| Delta::between(old.frame, row.frame));
            self.delta = Some(if let Some(delta) = delta {
                delta
            } else {
                self.state = FrameState {
                    value: self.kernel.create_state(control)?,
                    non_null: 0,
                };
                let mut delta = Delta::empty();
                for range in row.frame.segments() {
                    delta.push(FrameChange::Add, range);
                }
                delta
            });
        }
        let delta = self.delta.as_mut().expect("started exact window update");
        while delta.current < delta.count {
            let (change, range) = &mut delta.changes[delta.current];
            while range.start < range.end {
                if !delta.first && !work.visit() {
                    return Ok(WindowProgress::Pending);
                }
                delta.first = false;
                work.with_contribution(range.start, || {
                    with_update(
                        self.kernel.as_ref(),
                        input,
                        range.start,
                        control,
                        |update| {
                            self.kernel.change_frame_row(
                                &mut self.state,
                                update,
                                0,
                                *change,
                                control,
                            )
                        },
                    )
                })?;
                range.start += 1;
            }
            delta.current += 1;
        }
        // Only the retained frame is an observable SQL value. Intermediate
        // sums during restore, move and exclude remain in the wide domain.
        let output = self
            .kernel
            .build_final(std::iter::once(&self.state.value), control)?;
        let value = WindowRowResult::Value(output);
        self.delta = None;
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
