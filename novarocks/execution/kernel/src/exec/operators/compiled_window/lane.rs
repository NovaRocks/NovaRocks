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

//! One ordered input and one active output row. A suspension keeps the
//! completed calls of that row and resumes the next unfinished operation.
use super::super::compiled_window_geometry::{FrameCursor, FramePosition};
use super::history::Need;
use super::keys::KeyBatch;
use super::*;
use novarocks_functions::{
    EvaluationCheckpoints, WindowArgument, WindowFrameRows, WindowHistory, WindowProgress,
    WindowRow, WindowRowCursor, WindowWork,
};

#[derive(Default)]
struct CallState {
    frame: FrameCursor,
    cursor: Option<Box<dyn WindowRowCursor>>,
    callbacks: Option<Vec<CompiledExpressionInstance>>,
    // The bounds were located, but the aggregation or lookup suspended.
    current: Option<WindowRow>,
}

pub(super) struct Lane {
    pub(super) partition: Partition,
    pub(super) row: usize,
    pub(super) results: Vec<WindowRowResult>,
    calls: Vec<CallState>,
    active: bool,
    ordinal: usize,
    arrival: Option<Arrival>,
    batches: usize,
    keys: Stream,
    eof: bool,
}

impl Lane {
    pub(super) fn new(calls: usize) -> Self {
        Self {
            partition: Partition::default(),
            row: 0,
            results: Vec::with_capacity(calls),
            calls: (0..calls).map(|_| CallState::default()).collect(),
            active: false,
            ordinal: 0,
            arrival: None,
            batches: 0,
            keys: Stream::default(),
            eof: false,
        }
    }

    pub(super) fn accept(&mut self, chunk: Chunk) {
        debug_assert!(self.arrival.is_none() && !self.eof);
        if !chunk.is_empty() {
            self.arrival = Some(Arrival::new(self.batches, chunk));
        }
        self.batches += 1;
    }

    pub(super) fn finish(&mut self) {
        debug_assert!(self.arrival.is_none());
        self.eof = true;
        self.partition.closed = true;
    }

    fn retire(&mut self) {
        debug_assert!(self.partition.closed && self.row == self.partition.store.len());
        for state in &mut self.calls {
            state.cursor = None;
            state.frame = FrameCursor::default();
        }
        self.partition = Partition::default();
        self.ordinal += 1;
        self.row = 0;
        if let Some(arrival) = &mut self.arrival {
            arrival.resume(&mut self.partition);
            if arrival.exhausted() {
                self.arrival = None;
            }
        }
    }

    pub(super) fn drained(&self) -> bool {
        self.eof && self.row == self.partition.store.len()
    }

    pub(super) fn runnable(&self, wait: Wait) -> bool {
        self.active || self.arrival.is_some() || self.partition.ready(self.row, wait)
    }

    fn release(
        &mut self,
        plan: &WindowPlan,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<()> {
        // A partial row may still read a previous call's selected value.
        if self.active || self.row == 0 {
            return Ok(());
        }
        let mut needs: Vec<Need> = (0..plan.input_width).map(|_| Need::default()).collect();
        for (call, state) in plan.calls.iter().zip(&self.calls) {
            let cursor = state.cursor.as_ref().expect("completed window call");
            for (i, root) in call.arguments.iter().enumerate() {
                root.retain(&mut needs, cursor.history(WindowArgument::Logical(i)));
            }
            for (i, root) in call.order.iter().enumerate() {
                root.retain(&mut needs, cursor.history(WindowArgument::Order(i)));
            }
            // Only RANGE search can return to a past comparison key. The
            // projected boundary itself is read at the current output row.
            let mut column = 0;
            for offset in call.frame.offsets() {
                if matches!(offset, novarocks_local_program::WindowOffset::Range { .. }) {
                    call.frame_inputs[column + 1].retain(
                        &mut needs,
                        WindowHistory {
                            from: Some(0),
                            selected: None,
                        },
                    );
                    column += 2;
                } else {
                    column += 1;
                }
            }
        }
        self.partition.retire_peers(self.row, plan.wait);
        if plan.has_callbacks {
            self.partition.store.remember_callback_sources(self.row);
        }
        self.partition
            .store
            .release(self.row, &needs, control.construction_factory()?, control)
    }

    fn call(
        &mut self,
        plan: &WindowPlan,
        program: &Arc<LocalProgram>,
        schema: &ChunkSchemaRef,
        work: &mut WindowWork<'_>,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<bool> {
        use WindowProgress::{Complete, Pending};
        let ordinal = self.results.len();
        let state = &mut self.calls[ordinal];
        let call = &plan.calls[ordinal];
        let part = &self.partition;
        let input = call.input(part);
        let row = match state.current {
            Some(row) => row,
            None => {
                let (group, peer) = part.peer(self.row);
                let bounds = FramePosition {
                    row: self.row,
                    rows: part.store.len(),
                    group,
                    peer,
                    groups: &|i| part.group(i),
                    temporal: call.temporal,
                };
                let Complete(raw) =
                    state
                        .frame
                        .advance(&call.frame, &input, &bounds, work, control)?
                else {
                    return Ok(false);
                };
                let row = WindowRow {
                    position: self.row,
                    peer,
                    peer_ordinal: group,
                    frame: WindowFrameRows::resolve(raw, peer, self.row, call.frame.exclusion),
                };
                state.current = Some(row);
                row
            }
        };
        let context = WindowInvocationContext::partition(ordinal, self.ordinal);
        let step = super::super::aggregate_callbacks::with_instances(
            &mut state.callbacks,
            program,
            &call.callbacks,
            control,
            |borrowed| {
                if state.cursor.is_none() {
                    state.cursor = Some(call.kernel.clone().start_stream(
                        context,
                        call.class,
                        control.state_host(),
                        borrowed,
                    )?);
                }
                Ok(state
                    .cursor
                    .as_mut()
                    .expect("window call initialized")
                    .advance(&input, row, work, borrowed)?)
            },
        );
        let value = match step {
            Err(error) => {
                let cause = control.project_required_failure(error);
                let source = work
                    .contribution()
                    .and_then(|p| part.store.original(p).ok());
                return Err(cause.at_window_row(context, row, source));
            }
            Ok(Pending) => return Ok(false),
            Ok(Complete(value)) => value,
        };
        check_result(
            call,
            context,
            part.store.len(),
            self.row,
            &value,
            schema,
            control,
        )
        .map_err(|error| error.at_window_row(context, row, None))?;
        state.current = None;
        self.results.push(value);
        Ok(true)
    }

    /// One paid input visit includes the ordinary work of at most one row
    /// unlocked by it. Extra rows in a closed peer or tail pay independently.
    pub(super) fn advance(
        &mut self,
        plan: &WindowPlan,
        program: &Arc<LocalProgram>,
        schema: &ChunkSchemaRef,
        pages: WorkPages,
        work: &mut WindowWork<'_>,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<Option<Chunk>> {
        let allocator = AggregateAllocator(control.state_host());
        let mut checkpoints = EvaluationCheckpoints::new(control);
        let source = self.arrival.as_ref().map(|a| a.chunk.clone());
        let mut keys = None;
        let mut block: Option<WindowBatchCursor> = None;
        let mut paid = false;
        loop {
            if self.partition.closed && self.row == self.partition.store.len() {
                if self.partition.store.len() != 0 {
                    self.retire();
                }
                if self.eof {
                    break;
                }
            }
            if !self.active {
                if !self.partition.ready(self.row, plan.wait) {
                    let Some(arrival) = &mut self.arrival else {
                        break;
                    };
                    if !work.visit() {
                        break;
                    }
                    if keys.is_none() {
                        let chunk = source.as_ref().expect("accepted arrival");
                        keys = Some(KeyBatch::bind(
                            &plan.keys,
                            plan.partition_keys,
                            chunk.columns(),
                            chunk.len(),
                            allocator.clone(),
                            control,
                        )?);
                    }
                    let boundary = self.keys.at(
                        keys.as_ref().expect("bound keys"),
                        arrival.next,
                        allocator.clone(),
                        &mut checkpoints,
                    )?;
                    arrival.visit(&mut self.partition, boundary);
                    if arrival.exhausted() {
                        self.arrival = None;
                    }
                    paid = true;
                    continue;
                }
                if !paid && !work.visit() {
                    break;
                }
                paid = false;
                self.active = true;
            }
            while self.results.len() < self.calls.len() {
                if !self.call(plan, program, schema, work, control)? {
                    break;
                }
            }
            if self.results.len() < self.calls.len() {
                break;
            }
            if block.is_none() {
                block = Some(WindowBatchCursor::new(
                    self,
                    schema,
                    control.construction_factory()?,
                    control,
                )?);
            }
            let out = block.as_mut().expect("contiguous output");
            if !out.stage(self, plan, schema, pages, control)? {
                break;
            }
            self.row += 1;
            self.results.clear();
            self.active = false;
            if out.full(pages) {
                break;
            }
        }
        checkpoints.finish()?;
        if self.partition.closed && self.row == self.partition.store.len() && self.row != 0 {
            self.retire();
        }
        let result = block
            .map(|out| out.build(plan, schema, control))
            .transpose()?;
        if result.is_some() {
            self.release(plan, control)?;
        }
        Ok(result)
    }
}

/// Preserve the producer, output slot and row on a failed required value.
/// The output schema was bound before this advance. Verify the produced
/// value here before any later function has the opportunity to fail.
fn check_result(
    call: &CallPlan,
    context: WindowInvocationContext,
    partition_rows: usize,
    position: usize,
    value: &WindowRowResult,
    schema: &ChunkSchemaRef,
    control: &RuntimeKernelControl,
) -> ExecutionResult<()> {
    use super::super::analytic_shared::validate_analytic_output_column_typed;
    use novarocks_functions::{
        WindowDataSlot, WindowEvaluationFailure, WindowInvocationPhase,
        aggregate_host_allocator::HostAggregateAllocator, opaque_memory::OpaqueRetainedCharge,
    };
    use std::fmt::Write;
    let Some(output) = call.output else {
        return Ok(());
    };
    let expected = schema.slots()[output].field().data_type();
    let (actual, len) = match value {
        WindowRowResult::Value(array) => (array.data_type(), array.len()),
        WindowRowResult::Int64(_) => (&arrow::datatypes::DataType::Int64, 1),
        WindowRowResult::Float64(_) => (&arrow::datatypes::DataType::Float64, 1),
        WindowRowResult::Source { .. } | WindowRowResult::Null => {
            (call.kernel.contract().result_type().data_type(), 1)
        }
    };
    let Err(error) = validate_analytic_output_column_typed(output, actual, len, expected, 1) else {
        return Ok(());
    };
    let host = control.state_host();
    let mut work = EvaluationCheckpoints::new(control);
    let slot = WindowDataSlot::prepare(
        call.kernel.contract().clone(),
        context,
        partition_rows,
        HostAggregateAllocator::try_new(host.clone())?,
        &mut work,
    )?;
    work.finish()?;
    let bytes = validation_message_bytes(&error)?;
    let charge = OpaqueRetainedCharge::try_new(host)?;
    let reservation = charge.reserve_operation(bytes)?;
    let mut message = String::new();
    message
        .try_reserve_exact(bytes)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    write!(&mut message, "{error}").expect("measured window diagnostic");
    Err(
        WindowEvaluationFailure::InvocationData(slot.publish_at_output(
            WindowInvocationPhase::OutputValidation,
            Some(position),
            None,
            Some(output),
            message,
            reservation,
        ))
        .into(),
    )
}
fn validation_message_bytes(
    error: &super::super::analytic_shared::AnalyticOutputValidationFailure<'_>,
) -> Result<usize, KernelFailure> {
    struct Count(usize);
    impl std::fmt::Write for Count {
        fn write_str(&mut self, text: &str) -> std::fmt::Result {
            self.0 = self.0.checked_add(text.len()).ok_or(std::fmt::Error)?;
            Ok(())
        }
    }
    use std::fmt::Write;
    let mut count = Count(0);
    write!(&mut count, "{error}").map_err(|_| KernelFailure::ResourceExhausted)?;
    Ok(count.0)
}
