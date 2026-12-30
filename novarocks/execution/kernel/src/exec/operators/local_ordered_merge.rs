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
//! Hand individually ordered lanes to one reader that keeps their order.
//!
//! Every lane owns a FIFO with its own byte watermark, so a lane that is far
//! ahead waits without holding back the lane the reader needs next. The
//! reader keeps at most one batch per lane outside the queues. Sorting state
//! never leaves the lane that built it.

use super::{
    compiled_expression::RuntimeKernelControl,
    row_gather::{self, PageGather},
    sort::{
        creation::SortCreation,
        keys::{EncodedBatch, OrderKey},
    },
};
use crate::exec::chunk::{Chunk, ChunkSchemaRef};
use crate::exec::ordered_merge::{Head, MergePoll, OrderedMerge, Sources};
use crate::exec::pipeline::{
    chunk_buffer_memory_manager::{ChunkBufferMemoryManager, QueuedChunk},
    driver_step::DriverStep,
    input::PreparedInput,
    operator::{
        ConstructionFailure, ExitReason, InputConstructionFactory, InputEncodingPolicy, Operator,
        OperatorLifecycle,
    },
    operator_factory::OperatorFactory,
    schedule::observer::Observable,
    shape::{ControlStep, SinkKernel, SinkStep, Source, SourceDrain, SourceKernel, Transform},
    step::{NextStep, StepResult, WaitFact, WaitReason},
};
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
use crate::runtime::task::ExecutionResult;
use novarocks_functions::KernelFailure;
use novarocks_local_program::{LocalProgram, ProgramNodeId, StreamOrderingKey};
use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

#[derive(Default)]
struct LaneQueue {
    batches: VecDeque<QueuedChunk>,
    ended: bool,
}

struct Lane {
    queue: Mutex<LaneQueue>,
    retained: ChunkBufferMemoryManager,
    readable: Arc<Observable>,
    writable: Arc<Observable>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LaneHead {
    Batch,
    Pending,
    End,
}

/// The queues between the lanes of one Task and their single reader.
pub(crate) struct LocalOrderedMerge {
    lanes: Box<[Lane]>,
    closed: AtomicBool,
    closed_observable: Arc<Observable>,
}

impl LocalOrderedMerge {
    /// The lanes share `watermark` evenly. A lane always accepts one batch,
    /// even where the share rounds down to nothing.
    pub(crate) fn new(lanes: usize, watermark: usize) -> Arc<Self> {
        let share = (watermark / lanes.max(1)).max(1);
        Arc::new(Self {
            lanes: (0..lanes)
                .map(|_| Lane {
                    queue: Mutex::default(),
                    retained: ChunkBufferMemoryManager::new(share),
                    readable: Arc::new(Observable::new()),
                    writable: Arc::new(Observable::new()),
                })
                .collect(),
            closed: AtomicBool::new(false),
            closed_observable: Arc::new(Observable::new()),
        })
    }

    fn closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn publish(&self, lane: usize, chunk: Chunk, step: &DriverStep<'_>) -> ExecutionResult<()> {
        let lane = &self.lanes[lane];
        {
            let mut queue = lane.queue.lock().expect("ordered lane lock");
            // The reader closes under the same lock before it discards.
            if self.closed() {
                drop(queue);
                drop(chunk);
                return Ok(());
            }
            debug_assert!(!queue.ended, "ordered lane published after its end");
            lane.retained
                .publish(Some(step), &mut queue.batches, chunk)?;
        }
        lane.readable.notify_observers();
        Ok(())
    }

    fn end(&self, lane: usize) {
        let lane = &self.lanes[lane];
        lane.queue.lock().expect("ordered lane lock").ended = true;
        lane.readable.notify_observers();
    }

    fn head(&self, lane: usize) -> LaneHead {
        let queue = self.lanes[lane].queue.lock().expect("ordered lane lock");
        if !queue.batches.is_empty() {
            LaneHead::Batch
        } else if queue.ended {
            LaneHead::End
        } else {
            LaneHead::Pending
        }
    }

    fn take(&self, lane: usize) -> Option<Chunk> {
        let lane = &self.lanes[lane];
        let reopened = lane.writable.defer_notify();
        let mut queue = lane.queue.lock().expect("ordered lane lock");
        let entry = queue.batches.pop_front()?;
        if lane.retained.release(&entry) {
            reopened.arm();
        }
        drop(queue);
        Some(entry.chunk)
    }

    /// The reader needs no more rows. Producers drop what they still hold.
    fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        for lane in &self.lanes {
            let discarded = {
                let mut queue = lane.queue.lock().expect("ordered lane lock");
                let batches = std::mem::take(&mut queue.batches);
                for entry in &batches {
                    lane.retained.release(entry);
                }
                batches
            };
            drop(discarded);
            lane.writable.notify_observers();
        }
        self.closed_observable.notify_observers();
    }
}

pub(crate) struct LocalOrderedMergeSinkFactory {
    name: String,
    merge: Arc<LocalOrderedMerge>,
}

impl LocalOrderedMergeSinkFactory {
    pub(crate) fn new(owner_node_id: i32, merge: Arc<LocalOrderedMerge>) -> Self {
        Self {
            name: format!("LOCAL_MERGE_SINK (id={owner_node_id})"),
            merge,
        }
    }
}

impl OperatorFactory for LocalOrderedMergeSinkFactory {
    fn name(&self) -> &str {
        &self.name
    }
    /// One driver writes one lane, so `driver_id` names the lane.
    fn create(&self, dop: i32, driver_id: i32) -> Box<dyn Operator> {
        debug_assert_eq!(dop as usize, self.merge.lanes.len());
        Box::new(Transform::hydrating(LocalOrderedMergeSink {
            name: self.name.clone(),
            merge: self.merge.clone(),
            lane: driver_id as usize,
        }))
    }
    fn is_sink(&self) -> bool {
        true
    }
}

struct LocalOrderedMergeSink {
    name: String,
    merge: Arc<LocalOrderedMerge>,
    lane: usize,
}

/// A driver that fails or is canceled leaves its lane without an end. The
/// Task's own outcome stops the reader, which never sees a shorter input.
impl OperatorLifecycle for LocalOrderedMergeSink {
    fn name(&self) -> &str {
        &self.name
    }
}

impl InputEncodingPolicy for LocalOrderedMergeSink {}

impl SinkKernel for LocalOrderedMergeSink {
    fn poll_control(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        Ok(if self.merge.closed() {
            ControlStep::Withdrawn
        } else {
            ControlStep::Active
        })
    }
    fn control_observable(&self) -> Option<Arc<Observable>> {
        Some(self.merge.closed_observable.clone())
    }
    fn upstream_wait(&self) -> ExecutionResult<Option<WaitFact>> {
        let lane = &self.merge.lanes[self.lane];
        let observable = lane.writable.clone();
        let observed_generation = observable.generation();
        Ok(
            (lane.retained.is_full() && !self.merge.closed()).then_some(WaitFact {
                reason: WaitReason::Output,
                observable,
                observed_generation,
                deadline: None,
            }),
        )
    }
    fn consume(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        let chunk = input.into_chunk();
        if self.merge.closed() {
            return Ok(SinkStep::new(NextStep::Finished, 0));
        }
        let rows = chunk.len() as u64;
        if !chunk.is_empty() {
            ctx.checkpoint()?;
            self.merge.publish(self.lane, chunk, ctx)?;
        }
        Ok(SinkStep::new(NextStep::NeedInput, rows))
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        if !self.merge.closed() {
            ctx.check_publication()?;
            self.merge.end(self.lane);
        }
        Ok(SinkStep::new(NextStep::Finished, 0))
    }
}

pub(crate) struct LocalOrderedMergeSourceFactory {
    name: String,
    merge: Arc<LocalOrderedMerge>,
    program: Arc<LocalProgram>,
    node: ProgramNodeId,
    keys: Arc<[OrderKey]>,
    limit: Option<NonZeroUsize>,
    prompt: bool,
    error: Arc<RuntimeErrorState>,
}

impl LocalOrderedMergeSourceFactory {
    #[expect(
        clippy::too_many_arguments,
        reason = "The factory freezes one bound plan node."
    )]
    pub(crate) fn try_new(
        owner_node_id: i32,
        merge: Arc<LocalOrderedMerge>,
        program: Arc<LocalProgram>,
        node: ProgramNodeId,
        order: &[StreamOrderingKey],
        limit: Option<NonZeroUsize>,
        prompt: bool,
        error: Arc<RuntimeErrorState>,
    ) -> ExecutionResult<Self> {
        let layout = program.graph().nodes()[node.index()].output_layout();
        let keys = OrderKey::of_stream(layout, order, &error)?.into();
        Ok(Self {
            name: format!("LOCAL_MERGE_SOURCE (id={owner_node_id})"),
            merge,
            program,
            node,
            keys,
            limit,
            prompt,
            error,
        })
    }
}

impl OperatorFactory for LocalOrderedMergeSourceFactory {
    fn name(&self) -> &str {
        &self.name
    }
    fn create(&self, dop: i32, _: i32) -> Box<dyn Operator> {
        debug_assert_eq!(dop, 1, "one driver reads every ordered lane");
        Box::new(Source::new(LocalOrderedMergeSource {
            name: self.name.clone(),
            merge: self.merge.clone(),
            program: self.program.clone(),
            node: self.node,
            keys: self.keys.clone(),
            limit: self.limit,
            prompt: self.prompt,
            control: RuntimeKernelControl::new(self.error.clone()),
            state: None,
        }))
    }
    fn is_source(&self) -> bool {
        true
    }
}

#[derive(Default)]
struct Cursor {
    /// Rows of this lane before the held batch.
    first: usize,
    batch: Option<EncodedBatch>,
    ended: bool,
}

struct Cursors(Vec<Cursor>);

impl Sources for Cursors {
    fn head(&self, source: usize, position: usize) -> Head<'_> {
        let cursor = &self.0[source];
        if cursor.ended {
            return Head::End;
        }
        match cursor
            .batch
            .as_ref()
            .and_then(|batch| batch.key(position - cursor.first))
        {
            Some(key) => Head::Key(&[], key),
            None => Head::Pending,
        }
    }
}

struct State {
    schema: ChunkSchemaRef,
    core: OrderedMerge,
    cursors: Cursors,
    /// Lanes that must deliver a batch or their end before any comparison.
    missing: VecDeque<usize>,
    live: usize,
    encoding: Option<usize>,
    page: PageGather,
    /// Rows this level can still contribute.
    remaining: Option<usize>,
}

enum Progress {
    Intake(usize),
    End(usize),
    Compare,
    Flush,
    Wait(WaitFact),
    Exhausted,
}

struct LocalOrderedMergeSource {
    name: String,
    merge: Arc<LocalOrderedMerge>,
    program: Arc<LocalProgram>,
    node: ProgramNodeId,
    keys: Arc<[OrderKey]>,
    limit: Option<NonZeroUsize>,
    prompt: bool,
    control: RuntimeKernelControl,
    state: Option<State>,
}

impl OperatorLifecycle for LocalOrderedMergeSource {
    fn name(&self) -> &str {
        &self.name
    }
    fn creates_typed_storage(&self) -> bool {
        true
    }
    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        self.control.bind_construction_factory(factory);
    }
    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.control.bind_runtime_memory(state);
        Ok(())
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        if self.state.is_some() {
            return Ok(());
        }
        let layout = self.program.graph().nodes()[self.node.index()].output_layout();
        let schema = self
            .control
            .construction_factory()?
            .create_compiled_chunk_schema(layout)?;
        let lanes = self.merge.lanes.len();
        let mut cursors = Vec::new();
        cursors
            .try_reserve_exact(lanes)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        cursors.resize_with(lanes, Cursor::default);
        self.state = Some(State {
            schema,
            core: OrderedMerge::shared(lanes, None)?,
            cursors: Cursors(cursors),
            missing: (0..lanes).collect(),
            live: lanes,
            encoding: None,
            page: PageGather::default(),
            remaining: self.limit.map(NonZeroUsize::get),
        });
        Ok(())
    }
    fn begin_exit(&mut self, _: ExitReason) -> ExecutionResult<()> {
        self.merge.close();
        self.state = None;
        Ok(())
    }
}

fn resume() -> StepResult {
    StepResult::new(None, NextStep::Runnable, 0)
}

// Design: ADR-0471 (docs/adr/ADR-0471-merge-ordered-lanes-inside-each-task.md)
impl State {
    /// Only a lane without a head can make intake useful. A queued successor
    /// of a held batch cannot move the merge past another lane's gap.
    fn progress(&self, merge: &LocalOrderedMerge, prompt: bool, draining: bool) -> Progress {
        if self.live == 0 || self.remaining == Some(0) {
            return if self.page.is_empty() {
                Progress::Exhausted
            } else {
                Progress::Flush
            };
        }
        if self.missing.is_empty() {
            return Progress::Compare;
        }
        let mut intake = None;
        let mut wait = None;
        for (position, &lane) in self.missing.iter().enumerate() {
            let observable = &merge.lanes[lane].readable;
            let observed_generation = observable.generation();
            match merge.head(lane) {
                LaneHead::End => return Progress::End(position),
                LaneHead::Batch if !draining => return Progress::Intake(position),
                LaneHead::Batch => intake = Some(position),
                LaneHead::Pending => {
                    wait.get_or_insert_with(|| WaitFact {
                        reason: WaitReason::Input,
                        observable: observable.clone(),
                        observed_generation,
                        deadline: None,
                    });
                }
            }
        }
        if prompt && !self.page.is_empty() {
            return Progress::Flush;
        }
        // No lane in the gap can be skipped, so waiting for any one of them
        // cannot miss a wakeup that would allow progress.
        match (intake, wait) {
            (Some(position), _) => Progress::Intake(position),
            (None, Some(fact)) => Progress::Wait(fact),
            (None, None) => unreachable!("every missing lane was observed"),
        }
    }

    fn emit(&mut self, control: &RuntimeKernelControl) -> ExecutionResult<StepResult> {
        let creation = SortCreation::new(control.construction_factory()?, &self.schema);
        let page = self.page.finish(&creation, control)?;
        Ok(StepResult::new(Some(page), NextStep::Runnable, 0))
    }

    fn claim(
        &mut self,
        position: usize,
        merge: &LocalOrderedMerge,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<()> {
        let lane = self
            .missing
            .swap_remove_front(position)
            .expect("observed missing lane");
        let chunk = merge.take(lane).expect("one reader takes observed batches");
        let chunk = row_gather::align(
            chunk,
            &self.schema,
            control.construction_factory()?,
            control,
        )?;
        self.cursors.0[lane].batch = Some(EncodedBatch::new(Arc::new(chunk), control)?);
        self.encoding = Some(lane);
        Ok(())
    }

    fn accept(
        &mut self,
        lane: usize,
        start: usize,
        count: usize,
        ctx: &DriverStep<'_>,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<bool> {
        let policy = ctx.pages().output_policy();
        let cursor = &mut self.cursors.0[lane];
        let batch = cursor.batch.as_ref().expect("winner holds a batch");
        let count = self.remaining.map_or(count, |rows| rows.min(count));
        let mut accepted = 0;
        while accepted < count {
            let row = start - cursor.first + accepted;
            if !self.page.push(&batch.chunk, row, policy, control)? {
                break;
            }
            accepted += 1;
        }
        let rows = batch.chunk.len();
        if start - cursor.first + accepted == rows {
            cursor.first += rows;
            cursor.batch = None;
            self.missing.push_back(lane);
        }
        self.core.accept(accepted);
        if let Some(remaining) = &mut self.remaining {
            *remaining -= accepted;
        }
        Ok(accepted < count || self.page.len() == policy.max_rows.get() as usize)
    }
}

impl SourceKernel for LocalOrderedMergeSource {
    fn source_drain(&mut self) -> ExecutionResult<SourceDrain> {
        let merge = &self.merge;
        let state = self
            .state
            .as_ref()
            .ok_or(ConstructionFailure::MissingOwner)?;
        if state.encoding.is_some() {
            return Ok(SourceDrain::Ready);
        }
        Ok(match state.progress(merge, self.prompt, true) {
            Progress::Compare | Progress::End(_) | Progress::Flush => SourceDrain::Ready,
            Progress::Exhausted => {
                merge.close();
                SourceDrain::Finished
            }
            Progress::Intake(_) => SourceDrain::Intake,
            Progress::Wait(fact) => SourceDrain::Wait {
                fact,
                retained_work: !state.page.is_empty() || state.live > state.missing.len(),
            },
        })
    }

    fn poll_output(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let limit = ctx.pages().rows();
        let Self {
            merge,
            keys,
            prompt,
            control,
            state,
            ..
        } = self;
        let state = state.as_mut().ok_or(ConstructionFailure::MissingOwner)?;
        loop {
            control.checkpoint_execution()?;
            if let Some(lane) = state.encoding {
                let batch = state.cursors.0[lane]
                    .batch
                    .as_mut()
                    .expect("encoding a held batch");
                if !batch.encode(keys, control, ctx.step_work(), limit)? {
                    return Ok(resume());
                }
                state.encoding = None;
            }
            if ctx.step_work().remaining(limit) == 0 {
                return Ok(resume());
            }
            match state.progress(merge, *prompt, ctx.drains_source()) {
                Progress::Exhausted => {
                    merge.close();
                    return Ok(StepResult::new(None, NextStep::Finished, 0));
                }
                Progress::Flush => return state.emit(control),
                Progress::Wait(fact) => return Ok(StepResult::new(None, NextStep::Wait(fact), 0)),
                Progress::End(position) => {
                    ctx.step_work().take(limit, 1);
                    let lane = state
                        .missing
                        .swap_remove_front(position)
                        .expect("observed missing lane");
                    state.cursors.0[lane].ended = true;
                    state.live -= 1;
                }
                Progress::Intake(_) if ctx.drains_source() => return Ok(resume()),
                Progress::Intake(position) => {
                    ctx.step_work().take(limit, 1);
                    state.claim(position, merge, control)?;
                }
                Progress::Compare => {
                    match state.core.poll(&state.cursors, ctx.step_work(), limit) {
                        MergePoll::Winner {
                            source,
                            start,
                            count,
                        } => {
                            if state.accept(source, start, count, ctx, control)? {
                                return state.emit(control);
                            }
                        }
                        MergePoll::Yield => return Ok(resume()),
                        MergePoll::NeedHead(_) | MergePoll::End => {
                            unreachable!("every live lane has a head")
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
