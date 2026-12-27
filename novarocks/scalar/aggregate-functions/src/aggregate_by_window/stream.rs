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

//! A partition keeps one comparison state. The result position is independent
//! of later replacements and references the original value, including NULL.

use super::*;
use crate::aggregate_by_core::ByState;
use crate::aggregate_window_adapter::stream::{reserve_body, with_update};
use novarocks_failure_types::{FailureClass, FailureProjection};
use novarocks_functions::opaque_memory::OpaqueReservation;

struct Cursor {
    state: Running,
    fold: WindowFoldCursor,
    failure: Option<WindowEvaluationFailure>,
    _body: OpaqueReservation,
}

struct Running {
    owner: Arc<TrackedByWindow>,
    context: WindowInvocationContext,
    host: Arc<dyn AggregateStateAllocator>,
    allocator: HostAggregateAllocator,
    diagnostic: OpaqueRetainedCharge,
    diagnostic_bytes: usize,
    slot: Option<WindowDataSlot>,
    origin: WindowFrameOrigin,
    winner: Option<usize>,
    state: ByState<HostAggregateAllocator>,
    checked: Option<RetainedScalarOutput>,
}

pub(super) fn start(
    owner: Arc<TrackedByWindow>,
    context: WindowInvocationContext,
    host: Arc<dyn AggregateStateAllocator>,
    control: &dyn KernelEvaluationControl,
) -> Result<Box<dyn WindowRowCursor>, WindowEvaluationFailure> {
    let state = Running::new(owner, context, host.clone(), control)?;
    let body = reserve_body::<Cursor>(host)?;
    Ok(Box::new(Cursor {
        state,
        fold: WindowFoldCursor::default(),
        failure: None,
        _body: body,
    }))
}

impl Running {
    fn new(
        owner: Arc<TrackedByWindow>,
        context: WindowInvocationContext,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, WindowEvaluationFailure> {
        control.checkpoint(0)?;
        let partition_ordinal = context.partition_ordinal();
        let allocator = HostAggregateAllocator::try_new(host.clone())?;
        let diagnostic = OpaqueRetainedCharge::try_new(host.clone())?;
        let diagnostic_bytes = update_diagnostic_operation_bytes(&owner.contract, context)?;
        Ok(Running {
            checked: None,
            owner,
            context,
            host,
            state: ByState::new(allocator.clone()),
            allocator,
            diagnostic,
            diagnostic_bytes,
            slot: None,
            origin: WindowFrameOrigin {
                partition_ordinal,
                output_row: 0,
                partition: WindowRowRange { start: 0, end: 0 },
            },
            winner: None,
        })
    }
    fn prepare(
        &mut self,
        rows: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        self.origin.partition.end = rows;
        self.slot = Some(WindowDataSlot::prepare(
            self.owner.contract.clone(),
            self.context,
            rows,
            self.allocator.clone(),
            work,
        )?);
        Ok(())
    }
}

/// Single-segment consumers request one complete carrier. Drive the same
/// contribution cursor, then read its checked scalar without a second fold.
pub(super) fn collect(
    owner: Arc<TrackedByWindow>,
    input: WindowPartitionInput<'_>,
    context: WindowInvocationContext,
    host: Arc<dyn AggregateStateAllocator>,
    values: &mut WindowOutputScalars,
    work: &mut EvaluationCheckpoints<'_>,
    control: &dyn KernelEvaluationControl,
) -> Result<(HostAggregateAllocator, WindowDataSlot), WindowEvaluationFailure> {
    let mut state = Running::new(owner, context, host, control)?;
    let mut cursor = WindowFoldCursor::default();
    let finalization = state.owner.finalization();
    let full = input.full_input();
    state.prepare(full.partition_rows(), work)?;
    let mut peer_ordinal = 0;
    let mut all = |n| n;
    let mut visits = WindowWork::new(&mut all);
    for (position, frame) in input.retained_frames().enumerate() {
        if position == input.peers()[peer_ordinal].end {
            peer_ordinal += 1;
        }
        let row = WindowRow {
            position,
            frame,
            peer_ordinal,
            peer: input.peers()[peer_ordinal],
        };
        state.origin.output_row = position;
        let WindowProgress::Complete(_) =
            cursor.advance(&mut state, finalization, &full, row, &mut visits, control)?
        else {
            return Err(internal("unlimited BY partition suspended").into());
        };
        let checked = state.checked.as_ref().expect("completed BY frame");
        values.push_original_read(&checked.values, 0, checked.resources, work)?;
    }
    Ok((state.allocator, state.slot.expect("prepared BY diagnostic")))
}

impl WindowRowCursor for Cursor {
    fn advance(
        &mut self,
        input: &dyn WindowInputView,
        row: WindowRow,
        visits: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<WindowRowResult>, WindowEvaluationFailure> {
        if let Some(original) = &self.failure {
            return Err(original.clone());
        }
        let result = observed(control, |work, control| {
            let state = &mut self.state;
            if state.slot.is_none() {
                state.prepare(input.rows(), work)?;
            }
            state.origin.output_row = row.position;
            let finalization = state.owner.finalization();
            self.fold
                .advance(state, finalization, input, row, visits, control)
        });
        // Segmented delivery keeps only the winning source position.
        self.state.checked = None;
        if let Err(original) = &result {
            self.state.state.latch_failure();
            self.failure = Some(original.clone());
        }
        result
    }
    fn history(&self, _: WindowArgument) -> WindowHistory {
        WindowHistory {
            from: Some(0),
            selected: None,
        }
    }
}

impl WindowAccumulator for Running {
    fn reset(
        &mut self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), WindowEvaluationFailure> {
        self.winner = None;
        self.checked = None;
        self.state = self
            .owner
            .aggregate
            .create_state_with_allocator(Some(self.host.clone()), control)?;
        Ok(())
    }

    fn add(
        &mut self,
        input: &dyn WindowInputView,
        position: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), WindowEvaluationFailure> {
        self.checked = None;
        let reservation = self.diagnostic.reserve_operation(self.diagnostic_bytes)?;
        let kernel = &self.owner.aggregate;
        observed(control, |work, control| {
            match with_update(kernel.as_ref(), input, position, control, |update| {
                kernel.update_row_scalar(
                    &mut self.state,
                    update,
                    0,
                    &mut ScalarWork::new(Some(work)),
                )
            }) {
                Ok(won) => {
                    if won {
                        self.winner = Some(position);
                    }
                    Ok(())
                }
                Err(cause) if cause.failure_fact().class() == FailureClass::Data => Err(self
                    .slot
                    .as_ref()
                    .expect("prepared partition diagnostic")
                    .publish_frame_source(
                        WindowInvocationPhase::FrameUpdate,
                        self.origin,
                        Some(position),
                        cause,
                        reservation,
                    )
                    .into()),
                Err(cause) => Err(cause.into()),
            }
        })
    }

    fn finish(
        &mut self,
        _: &dyn WindowInputView,
        _: WindowRow,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowRowResult, WindowEvaluationFailure> {
        observed(control, |work, _| {
            let resources = ScalarOutputResources::from_tracked(
                self.owner.contract.result_type().data_type(),
                self.state.value.as_ref(),
                &mut ScalarWork::new(Some(work)),
            )
            .map_err(scalar_resource_failure)?;
            self.checked = Some(with_scalar_output_operation(
                resources,
                self.host.clone(),
                &self.allocator,
                work,
                |scalar_work| {
                    self.owner
                        .aggregate
                        .build_final_scalar(std::iter::once(&self.state), scalar_work)
                },
            )?);
            Ok(match self.winner {
                Some(position) => WindowRowResult::Source {
                    channel: WindowArgument::Logical(0),
                    position,
                },
                None => WindowRowResult::Null,
            })
        })
    }
}
