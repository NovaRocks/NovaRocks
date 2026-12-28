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

//! Cursor storage and position indexing shared by dedicated windows.

use novarocks_functions::opaque_memory::{OpaqueReservation, OpaqueRetainedCharge};
use novarocks_functions::{
    AggregateStateAllocator, EvaluatedArgument, KernelEvaluationControl, KernelFailure,
    WindowArgument, WindowInputView, WindowInvocationScratch, WindowProgress, WindowSegment,
    WindowWork,
    kernel_input::{EvaluationCheckpoints, logical_is_null},
};
use std::sync::Arc;

pub(super) fn reserve_body<C>(
    allocator: Arc<dyn AggregateStateAllocator>,
) -> Result<OpaqueReservation, KernelFailure> {
    OpaqueRetainedCharge::try_new(allocator)?.reserve_operation(size_of::<C>())
}

pub(super) const VALUE: WindowArgument = WindowArgument::Logical(0);
pub(super) const OFFSET: WindowArgument = WindowArgument::Logical(1);

/// A missing position requires a synthetic NULL. For nested layouts the
/// original take author may reject a null index, including in a child Union.
/// One null index depends only on the fixed layout, never the page length.
pub(super) struct MissingPosition {
    check_layout: bool,
}

impl MissingPosition {
    pub(super) fn new(contract: &novarocks_functions::WindowCallContract) -> Self {
        Self {
            check_layout: contract.result_type().data_type().is_nested(),
        }
    }

    pub(super) fn result(
        &mut self,
        input: &dyn WindowInputView,
        position: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<novarocks_functions::WindowRowResult, KernelFailure> {
        if self.check_layout {
            let array = input.segment(VALUE, position)?.argument.array();
            let mut work = EvaluationCheckpoints::new(control);
            novarocks_functions::selected_copy::preflight_take(array.as_ref(), &[None], |opaque| {
                if opaque { work.flush() } else { work.step() }
            })
            .map_err(|error| error.into_kernel())?;
            work.finish()?;
            self.check_layout = false;
        }
        Ok(novarocks_functions::WindowRowResult::Null)
    }
}

/// The partition is closed when building this index. Its capacity is the
/// number of actual input rows, independent of any requested offset.
pub(super) struct NonNullPositions {
    allocator: Arc<dyn AggregateStateAllocator>,
    positions: Option<WindowInvocationScratch<usize>>,
    next: usize,
}

impl NonNullPositions {
    pub(super) fn new(allocator: Arc<dyn AggregateStateAllocator>) -> Self {
        Self {
            allocator,
            positions: None,
            next: 0,
        }
    }

    pub(super) fn advance(
        &mut self,
        input: &dyn WindowInputView,
        visits: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<&[usize]>, KernelFailure> {
        if self.positions.is_none() {
            self.positions = Some(WindowInvocationScratch::try_with_capacity(
                input.rows(),
                Arc::clone(&self.allocator),
                control,
            )?);
        }
        let positions = self
            .positions
            .as_mut()
            .expect("initialized non-null positions");
        let mut work = EvaluationCheckpoints::new(control);
        let mut current: Option<WindowSegment<'_>> = None;
        let rows = input.rows();
        while self.next < rows {
            if !visits.visit() {
                work.finish()?;
                return Ok(WindowProgress::Pending);
            }
            let segment = match current {
                Some(segment) if self.next < segment.rows.end => segment,
                _ => input.segment(VALUE, self.next)?,
            };
            let (array, address) = segment.value(self.next)?;
            if !logical_is_null(array.as_ref(), address, 1, &mut work)? {
                positions.try_push(self.next, control)?;
            }
            self.next += 1;
            current = Some(segment);
            work.step()?;
        }
        work.finish()?;
        Ok(WindowProgress::Complete(positions.as_slice()))
    }
}

/// The complete single-segment entrypoint borrows its input and has no
/// persistent driver work account. Preserve selected and broadcast addressing.
pub(super) fn non_null_positions(
    source: EvaluatedArgument<'_>,
    rows: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Vec<usize>, KernelFailure> {
    let mut positions = Vec::new();
    work.flush()?;
    positions
        .try_reserve_exact(rows)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    work.flush()?;
    for row in 0..rows {
        if !logical_is_null(source.array().as_ref(), source.value_row(row, row), 1, work)? {
            positions.push(row);
        }
        work.step()?;
    }
    Ok(positions)
}
