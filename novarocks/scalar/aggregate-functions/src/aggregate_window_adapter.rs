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

//! Aggregate OVER through an installed aggregate kernel with inline state.
//!
//! Each row's value is the aggregate's own result over exactly the rows of
//! that row's frame, using the aggregate's own operations and emitter.
//! NULL handling, exact accumulation, type rules and the
//! finalize-time result checks are therefore the plain aggregate's, frame by
//! frame. An empty frame folds no row and emits the aggregate's value for a
//! group without input (NULL for SUM, MIN and MAX).
//!
//! SUM and AVG share the same frame transitions for complete and streamed
//! partitions. A DISTINCT call owns its own key table. Only ordinary
//! retractable overloads can subtract values or restore prior exclusions.
//!
//! Closed, single-segment consumers can also request a complete partition.
//! That contract checks every result before selection and retains one copy
//! of each inline state. A streaming cursor owns only its current state,
//! unfinished changes and one checked result.

use novarocks_functions::kernel_control::{
    KernelControlObservation, compile_failure, internal, invalid,
};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::{
    AggregateKernelPhase, AggregateStateMemoryPolicy, KernelEvaluationControl, KernelFailure,
    PreparedAggregateKernel, PreparedWindowKernel, SelectedAggregateUpdateInput, SelectedValues,
    Selection, WindowCallContract, WindowFrameRows, WindowKernelPartition, WindowPartitionInput,
    WindowRowRange,
};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};
use std::{alloc::Layout, fmt, sync::Arc};

pub(crate) mod stream;
#[path = "aggregate_window_adapter_tracked.rs"]
pub(super) mod tracked;
pub(super) use tracked::{TrackedWindowOwner, admit_frame_modifiers, admit_known_frame_modifiers};

/// An aggregate without retraction can only append to an intact prefix.
/// Even removing the last row invalidates that state for the next frame.
pub(super) fn append_from(
    previous: Option<WindowFrameRows>,
    frame: WindowFrameRows,
) -> Option<usize> {
    let last = previous?;
    let raw = frame.raw();
    (!last.has_exclusion()
        && !frame.has_exclusion()
        && last.raw().start == raw.start
        && last.raw().end <= raw.end)
        .then_some(last.raw().end)
}

/// States whose final values one partition begin builds per emitter call.
/// The values are checked and dropped; output emission builds its own.
const RESULT_CHECK_BLOCK: usize = 4096;

/// Only the running frame needs a count to distinguish zero from no values.
/// Neither aggregate state nor the snapshots retained for emission carry it.
pub(super) struct FrameState<S> {
    pub(super) value: S,
    pub(super) non_null: usize,
}

#[derive(Clone, Copy)]
pub(super) enum FrameChange {
    Add,
    Remove,
}

/// An installed aggregate kernel whose window frames copy its inline state.
/// The copy is exact, owns no heap and runs no aggregate work; a kernel whose
/// prepared state retains heap reports it here as a refusal.
pub(super) trait InlineAggregateWindowKernel: PreparedAggregateKernel {
    fn copy_state(&self, state: &Self::State) -> Result<Self::State, KernelFailure>;

    /// Strict first-winner and Boolean folds can consume repeated inputs.
    fn ignores_repetitions(&self) -> bool {
        false
    }

    fn uses_numeric_frames(&self) -> bool {
        false
    }
    fn can_remove(&self, _: &Self::State) -> bool {
        false
    }
    fn can_retract(&self) -> bool {
        false
    }

    fn change_frame_row(
        &self,
        state: &mut FrameState<Self::State>,
        prepared: &Self::PreparedUpdateBatch<'_>,
        row: usize,
        change: FrameChange,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        match change {
            FrameChange::Add => self.update_row(&mut state.value, prepared, row, control),
            FrameChange::Remove => Err(internal("aggregate does not support frame retraction")),
        }
    }
}

/// Both frames are contiguous. Rows entering the frame cost the same either
/// way, so compare the work of removing the old rows to rereading the overlap.
fn reusable_rows(
    previous: WindowFrameRows,
    frame: WindowFrameRows,
    can_retract: bool,
) -> Option<WindowRowRange> {
    let old = previous.raw();
    if append_from(Some(previous), frame).is_some() {
        return Some(old);
    }
    if !can_retract {
        return None;
    }
    let new = frame.raw();
    let kept = WindowRowRange {
        start: old.start.max(new.start),
        end: old.end.min(new.end),
    };
    let overlap = kept.end.saturating_sub(kept.start);
    (overlap > old.end - old.start - overlap).then_some(kept)
}

fn outside(range: WindowRowRange, kept: WindowRowRange) -> impl Iterator<Item = usize> {
    (range.start..kept.start).chain(kept.end..range.end)
}

pub(super) struct PreparedAggregateWindow<K: InlineAggregateWindowKernel> {
    key: Option<novarocks_value_arrays::hash_eq::PreparedKeyOperations>,
    aggregate: Arc<K>,
    contract: Arc<WindowCallContract>,
}

impl<K: InlineAggregateWindowKernel> fmt::Debug for PreparedAggregateWindow<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedAggregateWindow")
            .field("aggregate", &self.aggregate)
            .finish_non_exhaustive()
    }
}

/// The same installed owner passes its already-prepared Single aggregate.
pub(super) fn prepare<K: InlineAggregateWindowKernel>(
    aggregate: Arc<K>,
    contract: Arc<WindowCallContract>,
    control: &dyn PureCompileControl,
) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::FunctionSpecialization)
        .map_err(compile_failure)?;
    let result = (|| {
        let source = aggregate.contract();
        let exact = contract
            .aggregate()
            .is_some_and(|window| Arc::ptr_eq(window, source))
            && source.phase() == AggregateKernelPhase::Single
            && source.state_input_type().is_none();
        work.step().map_err(compile_failure)?;
        if !exact {
            return Err(invalid(
                "aggregate OVER requires its exact Single aggregate preparation",
            ));
        }
        let distinct = source.distinct();
        work.step().map_err(compile_failure)?;
        let key = if distinct && !aggregate.ignores_repetitions() {
            if !aggregate.uses_numeric_frames() || source.logical_argument_types().len() != 1 {
                return Err(invalid("aggregate OVER DISTINCT has no window adapter"));
            }
            Some(novarocks_functions::aggregate_distinct_key::prepare(
                source
                    .logical_argument_types()
                    .next()
                    .expect("one numeric input"),
                &mut work,
            )?)
        } else {
            None
        };
        let ordered = !source.order_keys().is_empty();
        work.step().map_err(compile_failure)?;
        if ordered {
            return Err(invalid(
                "aggregate OVER with function ORDER BY has no window adapter",
            ));
        }
        let inline = aggregate.memory_policy() == AggregateStateMemoryPolicy::FixedZero;
        work.step().map_err(compile_failure)?;
        if !inline {
            return Err(invalid(
                "aggregate OVER requires an inline state without retained heap",
            ));
        }
        // An aggregate's own NULL rule decides which inputs it folds; the
        // adapter has no second rule that IGNORE NULLS could select.
        let ignore_nulls = contract.options().ignore_nulls();
        work.step().map_err(compile_failure)?;
        if ignore_nulls {
            return Err(invalid("aggregate OVER IGNORE NULLS is unsupported"));
        }
        work.flush().map_err(compile_failure)?;
        let prepared: Arc<dyn PreparedWindowKernel> = Arc::new(PreparedAggregateWindow {
            key,
            aggregate,
            contract,
        });
        work.flush().map_err(compile_failure)?;
        Ok(prepared)
    })();
    if result.as_ref().is_err_and(KernelFailure::is_interruption) {
        return result;
    }
    work.finish().map_err(compile_failure)?;
    result
}

struct AggregateWindowPartition<K: InlineAggregateWindowKernel> {
    prepared: Arc<PreparedAggregateWindow<K>>,
    /// One folded frame state per partition row.
    states: Box<[K::State]>,
    _reservation: Option<novarocks_functions::opaque_memory::OpaqueReservation>,
    closed: bool,
}

/// Run one lifecycle step under an observation of the original control, so
/// every original failure stays primary over this scope's own tail.
fn observed<T>(
    original: &dyn KernelEvaluationControl,
    operation: impl FnOnce(
        &mut EvaluationCheckpoints<'_>,
        &dyn KernelEvaluationControl,
    ) -> Result<T, KernelFailure>,
) -> Result<T, KernelFailure> {
    let control = KernelControlObservation::new(original);
    let result = (|| {
        control.checkpoint(0)?;
        let mut work = EvaluationCheckpoints::new(&control);
        let result = operation(&mut work, &control);
        if result.as_ref().is_err_and(KernelFailure::is_interruption) {
            return result;
        }
        work.finish()?;
        result
    })();
    control.finish(result)
}

fn reserve<T>(rows: usize, work: &mut EvaluationCheckpoints<'_>) -> Result<Vec<T>, KernelFailure> {
    Layout::array::<T>(rows).map_err(|_| KernelFailure::ResourceExhausted)?;
    work.flush()?;
    let mut values = Vec::new();
    values
        .try_reserve_exact(rows)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    work.flush()?;
    Ok(values)
}

impl<K: InlineAggregateWindowKernel> PreparedAggregateWindow<K> {
    /// Fold every frame of one complete partition into its own state.
    fn fold_frames(
        &self,
        input: WindowPartitionInput<'_>,
        states: &mut Vec<K::State>,
        work: &mut EvaluationCheckpoints<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let full = input.full_input();
        let rows = full.partition_rows();
        let update = SelectedAggregateUpdateInput::try_new(
            self.aggregate.contract(),
            Selection::all(rows),
            full.logical_arguments(),
            &[],
            control,
        )?;
        let prepared = self.aggregate.prepare_update(update, control)?;
        let mut running: Option<(WindowFrameRows, FrameState<K::State>)> = None;
        for frame in input.retained_frames() {
            work.flush()?;
            let raw = frame.raw();
            if frame.has_exclusion() {
                running = None;
                let mut state = self.aggregate.create_state(control)?;
                for row in frame.segments().flat_map(|s| s.start..s.end) {
                    self.aggregate
                        .update_row(&mut state, &prepared, row, control)?;
                    work.step()?;
                }
                states.push(state);
            } else if raw.start == raw.end {
                states.push(self.aggregate.create_state(control)?);
            } else {
                let (mut state, kept) = if let Some((previous, mut state)) = running.take()
                    && let Some(kept) = reusable_rows(previous, frame, self.aggregate.can_retract())
                {
                    for row in outside(previous.raw(), kept) {
                        self.aggregate.change_frame_row(
                            &mut state,
                            &prepared,
                            row,
                            FrameChange::Remove,
                            control,
                        )?;
                        work.step()?;
                    }
                    (state, kept)
                } else {
                    let state = FrameState {
                        value: self.aggregate.create_state(control)?,
                        non_null: 0,
                    };
                    (
                        state,
                        WindowRowRange {
                            start: raw.start,
                            end: raw.start,
                        },
                    )
                };
                for row in outside(raw, kept) {
                    self.aggregate.change_frame_row(
                        &mut state,
                        &prepared,
                        row,
                        FrameChange::Add,
                        control,
                    )?;
                    work.step()?;
                }
                states.push(self.aggregate.copy_state(&state.value)?);
                running = Some((frame, state));
            }
            work.step()?;
        }
        if states.len() != rows {
            return Err(internal(
                "aggregate OVER frames differ from their complete partition",
            ));
        }
        Ok(())
    }
}

impl<K: InlineAggregateWindowKernel> PreparedWindowKernel for PreparedAggregateWindow<K> {
    fn start_stream(
        self: Arc<Self>,
        _: novarocks_functions::WindowInvocationContext,
        class: novarocks_functions::WindowClass,
        host: Arc<dyn novarocks_functions::AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<
        Box<dyn novarocks_functions::WindowRowCursor>,
        novarocks_functions::WindowEvaluationFailure,
    > {
        stream::start(&self, class, host, control)
    }

    fn access(&self) -> novarocks_functions::WindowAccess {
        use novarocks_functions::WindowAccess;
        WindowAccess::Frame
    }

    fn finalization(&self) -> novarocks_functions::WindowFinalization {
        novarocks_functions::WindowFinalization::Reusable
    }

    fn contract(&self) -> &Arc<WindowCallContract> {
        &self.contract
    }

    fn partition_retention(
        &self,
        rows: usize,
    ) -> Result<novarocks_functions::WindowPartitionRetention, KernelFailure> {
        use novarocks_functions::WindowPartitionRetention;
        if self.key.is_some() {
            return Ok(WindowPartitionRetention::AllocationTracked);
        }
        self.partition_retained_upper_bound(rows)
            .map(|bytes| WindowPartitionRetention::RowBounded { bytes })
    }

    fn begin_partition_evaluated<'a>(
        self: Arc<Self>,
        input: WindowPartitionInput<'a>,
        _: novarocks_functions::WindowInvocationContext,
        host: Option<Arc<dyn novarocks_functions::AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition + 'a>, novarocks_functions::WindowEvaluationFailure>
    {
        self.begin_with_allocator(input, host, control)
            .map_err(Into::into)
    }

    fn partition_retained_upper_bound(&self, rows: usize) -> Result<usize, KernelFailure> {
        if self.key.is_some() {
            return Err(invalid("DISTINCT numeric window requires a host allocator"));
        }
        Self::state_bytes(rows)
    }
    fn begin_partition<'a>(
        self: Arc<Self>,
        input: WindowPartitionInput<'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition + 'a>, KernelFailure> {
        self.begin_with_allocator(input, None, control)
    }
}

impl<K: InlineAggregateWindowKernel> PreparedAggregateWindow<K> {
    fn state_bytes(rows: usize) -> Result<usize, KernelFailure> {
        let heap = Layout::array::<K::State>(rows)
            .map_err(|_| KernelFailure::ResourceExhausted)?
            .size();
        size_of::<AggregateWindowPartition<K>>()
            .checked_add(heap)
            .ok_or(KernelFailure::ResourceExhausted)
    }

    fn begin_with_allocator<'a>(
        self: Arc<Self>,
        input: WindowPartitionInput<'a>,
        host: Option<Arc<dyn novarocks_functions::AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition + 'a>, KernelFailure> {
        observed(control, |work, control| {
            let exact = std::ptr::eq(input.full_input().contract(), self.contract.as_ref());
            work.step()?;
            if !exact {
                return Err(invalid(
                    "aggregate OVER partition differs from its exact prepared contract",
                ));
            }
            let rows = input.full_input().partition_rows();
            let bytes = Self::state_bytes(rows)?;
            let reservation = if self.key.is_some() {
                let allocator = host
                    .clone()
                    .ok_or_else(|| invalid("DISTINCT numeric window requires a host allocator"))?;
                Some(
                    novarocks_functions::opaque_memory::OpaqueRetainedCharge::try_new(allocator)?
                        .reserve_operation(bytes)?,
                )
            } else {
                None
            };
            let mut states = reserve(rows, work)?;
            if rows > 0 && self.aggregate.uses_numeric_frames() {
                let mut frames =
                    stream::NumericFrames::new(&self, self.aggregate.create_state(control)?, host)?;
                let mut grant = |n| n;
                let mut budget = novarocks_functions::WindowWork::new(&mut grant);
                for frame in input.retained_frames() {
                    let novarocks_functions::WindowProgress::Complete(()) =
                        frames.advance_frame(&input.full_input(), frame, &mut budget, control)?
                    else {
                        return Err(internal("unlimited numeric window work was exhausted"));
                    };
                    states.push(frames.snapshot()?);
                    work.step()?;
                }
            } else if rows > 0 {
                self.fold_frames(input, &mut states, work, control)?;
            }
            // Every frame's result is required, whatever output is demanded.
            for block in states.chunks(RESULT_CHECK_BLOCK) {
                work.flush()?;
                drop(self.aggregate.build_final(block.iter(), control)?);
                work.flush()?;
            }
            let states = states.into_boxed_slice();
            work.flush()?;
            let partition = Box::new(AggregateWindowPartition {
                prepared: self,
                _reservation: reservation,
                states,
                closed: false,
            }) as Box<dyn WindowKernelPartition>;
            work.flush()?;
            Ok(partition)
        })
    }
}

impl<K: InlineAggregateWindowKernel> WindowKernelPartition for AggregateWindowPartition<K> {
    fn evaluate<'a>(
        &mut self,
        selection: Selection<'a>,
        row_capacity: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        if self.closed {
            return Err(KernelFailure::InstanceFailed);
        }
        let result = observed(control, |work, control| {
            let valid =
                selection.batch_rows() == self.states.len() && selection.len() <= row_capacity;
            work.step()?;
            if !valid {
                return Err(invalid(
                    "aggregate OVER output differs from its partition or host row grant",
                ));
            }
            let aggregate = &self.prepared.aggregate;
            let output = if selection.is_all() {
                aggregate.build_final(self.states.iter(), control)?
            } else {
                let mut selected = reserve(selection.len(), work)?;
                for row in selection.iter() {
                    selected.push(&self.states[row]);
                    work.step()?;
                }
                work.flush()?;
                aggregate.build_final(selected.into_iter(), control)?
            };
            SelectedValues::try_new_observed::<KernelFailure>(
                selection,
                self.prepared.contract.result_type().data_type(),
                output,
                Box::default(),
                || work.step(),
            )
        });
        if result.is_err() {
            self.closed = true;
        }
        result
    }

    fn finish(&mut self, control: &dyn KernelEvaluationControl) -> Result<(), KernelFailure> {
        if self.closed {
            return Err(KernelFailure::InstanceFailed);
        }
        self.closed = true;
        observed(control, |work, _| {
            self.states = Box::default();
            self._reservation = None;
            work.step()
        })
    }

    fn retained_bytes(&self) -> usize {
        size_of::<Self>() + self.states.len() * size_of::<K::State>()
    }
}

#[cfg(test)]
mod tests;
