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

//! FIRST_VALUE, LAST_VALUE and NTH_VALUE over retained frame segments.
//! Input/geometry and immutable contract backing remain under their host owners.

mod stream;

use crate::window_selection::{OFFSET, VALUE, non_null_positions};
use arrow_array::{Array, ArrayRef, Int64Array, UInt64Array};
use novarocks_functions::control_values::visit_indexed_value_offsets;
use novarocks_functions::kernel_control::{internal, invalid, invalid_function_argument};
use novarocks_functions::kernel_input::{EvaluationCheckpoints, logical_is_null};
use novarocks_functions::{
    AggregateStateAllocator, KernelEvaluationControl, KernelFailure, PreparedWindowKernel,
    SelectedValues, Selection, WindowCallContract, WindowClass, WindowEvaluationFailure,
    WindowFrameRows, WindowInputView, WindowInvocationContext, WindowKernelPartition,
    WindowPartitionInput, WindowRowCursor, WindowRowRange,
};
use novarocks_scalar_types::WindowFrameExclusion;
use std::{alloc::Layout, ops::Range, sync::Arc};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ValueOperation {
    First,
    Last,
    Nth,
}

#[derive(Debug)]
pub(super) struct PreparedValue {
    pub(super) contract: Arc<WindowCallContract>,
    pub(super) operation: ValueOperation,
}

struct ValuePartition<'a> {
    prepared: Arc<PreparedValue>,
    input: WindowPartitionInput<'a>,
    positions: Option<Vec<usize>>,
    closed: bool,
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

fn copy_plan(
    input: novarocks_functions::EvaluatedArgument<'_>,
    indices: &[Option<u64>],
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    // These are actual delegated take-plan scratch and UInt64 values/bitmap
    // representations. They do not authorize the Arrow copy's host MEM scope.
    Layout::array::<Range<usize>>(indices.len()).map_err(|_| KernelFailure::ResourceExhausted)?;
    Layout::array::<u64>(indices.len()).map_err(|_| KernelFailure::ResourceExhausted)?;
    let bitmap = indices
        .len()
        .checked_add(7)
        .ok_or(KernelFailure::ResourceExhausted)?
        / 8;
    Layout::array::<u8>(bitmap).map_err(|_| KernelFailure::ResourceExhausted)?;
    work.flush()?;
    match novarocks_functions::selected_copy::preflight_take(
        input.array().as_ref(),
        indices,
        |opaque| {
            if opaque { work.flush() } else { work.step() }
        },
    ) {
        Ok(()) => work.flush(),
        Err(source) => Err(source.into_kernel()),
    }
}

/// An empty original frame precedes offset validation. An empty retained
/// set after EXCLUDE does not suppress an invalid NTH_VALUE argument.
fn requested_index(
    operation: ValueOperation,
    input: &dyn WindowInputView,
    row: usize,
    frame: WindowFrameRows,
) -> Result<Option<usize>, KernelFailure> {
    if frame.raw().start == frame.raw().end {
        return Ok(None);
    }
    if operation != ValueOperation::Nth {
        return Ok(Some(0));
    }
    let (array, address) = input.value(OFFSET, row)?;
    let offsets = array
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| invalid("NTH_VALUE offset requires its selected BIGINT carrier"))?;
    if offsets.is_null(address) {
        return Ok(None);
    }
    let n = offsets.value(address);
    if n < 1 {
        return Err(invalid_function_argument("Offset must be at least 1"));
    }
    Ok(usize::try_from(n - 1).ok())
}

fn selected_position(
    operation: ValueOperation,
    frame: WindowFrameRows,
    mut index: usize,
    positions: Option<&[usize]>,
) -> Option<usize> {
    let mut spans = frame.segments();
    let last = operation == ValueOperation::Last;
    loop {
        let span = if last {
            spans.next_back()?
        } else {
            spans.next()?
        };
        if let Some(positions) = positions {
            let start = positions.partition_point(|p| *p < span.start);
            let end = positions.partition_point(|p| *p < span.end);
            let members = &positions[start..end];
            if index < members.len() {
                return Some(
                    members[if last {
                        members.len() - 1 - index
                    } else {
                        index
                    }],
                );
            }
            index -= members.len();
        } else {
            let len = span.end - span.start;
            if index < len {
                return Some(if last {
                    span.end - 1 - index
                } else {
                    span.start + index
                });
            }
            index -= len;
        }
    }
}

impl PreparedWindowKernel for PreparedValue {
    fn start_stream(
        self: Arc<Self>,
        _: WindowInvocationContext,
        class: WindowClass,
        allocator: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowRowCursor>, WindowEvaluationFailure> {
        control.checkpoint(0)?;
        stream::begin(&self, class, allocator)
    }

    fn access(&self) -> novarocks_functions::WindowAccess {
        use novarocks_functions::WindowAccess;
        match self.operation {
            ValueOperation::First | ValueOperation::Last => WindowAccess::Frame,
            ValueOperation::Nth => WindowAccess::Partition,
        }
    }

    fn contract(&self) -> &Arc<WindowCallContract> {
        &self.contract
    }

    fn partition_retained_upper_bound(&self, rows: usize) -> Result<usize, KernelFailure> {
        let layout = Layout::array::<usize>(rows).map_err(|_| KernelFailure::ResourceExhausted)?;
        let heap = if self.contract.options().ignore_nulls() {
            layout.size()
        } else {
            0
        };
        size_of::<ValuePartition<'_>>()
            .checked_add(heap)
            .ok_or(KernelFailure::ResourceExhausted)
    }

    fn begin_partition<'a>(
        self: Arc<Self>,
        input: WindowPartitionInput<'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition + 'a>, KernelFailure> {
        control.checkpoint(0)?;
        let same = std::ptr::eq(input.full_input().contract(), self.contract.as_ref());
        control.checkpoint(1)?;
        if !same {
            return Err(invalid(
                "window value partition differs from its original prepared contract",
            ));
        }
        let mut work = EvaluationCheckpoints::new(control);
        let result = (|| {
            let rows = input.full_input().partition_rows();
            self.partition_retained_upper_bound(rows)?;
            let source = input.full_input().logical_arguments()[0];
            let positions = self
                .contract
                .options()
                .ignore_nulls()
                .then(|| non_null_positions(source, rows, &mut work))
                .transpose()?;
            let mut missing = false;
            for (row, frame) in input.retained_frames().enumerate() {
                let index = requested_index(self.operation, &input.full_input(), row, frame)?;
                missing |= index
                    .and_then(|i| selected_position(self.operation, frame, i, positions.as_deref()))
                    .is_none();
                work.step()?;
            }
            if missing {
                copy_plan(source, &[None], &mut work)?;
            }
            work.flush()?;
            let partition = Box::new(ValuePartition {
                prepared: self,
                input,
                positions,
                closed: false,
            }) as Box<dyn WindowKernelPartition>;
            work.flush()?;
            Ok(partition)
        })();
        work.finish_result(result)
    }
}

impl ValuePartition<'_> {
    fn result_address(&self, row: usize) -> Result<Option<usize>, KernelFailure> {
        let raw = *self
            .input
            .frames()
            .get(row)
            .ok_or_else(|| invalid("window value row outside partition"))?;
        let peers = self.input.peers();
        let peer = peers[peers.partition_point(|peer| peer.end <= row)];
        let exclusion = self
            .prepared
            .contract
            .options()
            .frame()
            .map_or(WindowFrameExclusion::NoOthers, |frame| frame.exclusion);
        let frame = WindowFrameRows::resolve(raw, peer, row, exclusion);
        let input = self.input.full_input();
        let index = requested_index(self.prepared.operation, &input, row, frame)?;
        let target = index.and_then(|i| {
            selected_position(self.prepared.operation, frame, i, self.positions.as_deref())
        });
        Ok(target.map(|p| input.logical_arguments()[0].value_row(p, p)))
    }
}

impl WindowKernelPartition for ValuePartition<'_> {
    fn visit_output_row_offsets(
        &self,
        row: usize,
        visit: &mut dyn FnMut(usize, usize) -> Result<(), KernelFailure>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        if let Some(index) = self.result_address(row)? {
            let source = self.input.full_input().logical_arguments()[0];
            visit_indexed_value_offsets(source.array().as_ref(), index, 0, visit, control)?;
        }
        Ok(())
    }

    fn evaluate<'s>(
        &mut self,
        selection: Selection<'s>,
        row_capacity: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'s>, KernelFailure> {
        if self.closed {
            return Err(KernelFailure::InstanceFailed);
        }
        let result = (|| {
            control.checkpoint(0)?;
            let mut work = EvaluationCheckpoints::new(control);
            let result = (|| {
                let shape = selection.batch_rows() == self.input.full_input().partition_rows()
                    && selection.len() <= row_capacity;
                work.step()?;
                if !shape {
                    return Err(invalid(
                        "window value output differs from its partition or host row grant",
                    ));
                }
                let mut indices = reserve::<Option<u64>>(selection.len(), &mut work)?;
                for row in selection.iter() {
                    indices.push(
                        self.result_address(row)?
                            .map(u64::try_from)
                            .transpose()
                            .map_err(|_| KernelFailure::ResourceExhausted)?,
                    );
                    work.step()?;
                }
                let source = self.input.full_input().logical_arguments()[0];
                copy_plan(source, &indices, &mut work)?;
                work.flush()?;
                let indices = UInt64Array::from(indices);
                work.flush()?;
                let copied = arrow_select::take::take(source.array().as_ref(), &indices, None);
                work.flush()?;
                let copied: ArrayRef =
                    copied.map_err(|_| internal("window value Arrow take failed"))?;
                SelectedValues::try_new_observed::<KernelFailure>(
                    selection,
                    self.prepared.contract.result_type().data_type(),
                    copied,
                    Box::default(),
                    || work.step(),
                )
            })();
            if result.as_ref().is_err_and(KernelFailure::is_interruption) {
                return result;
            }
            work.finish()?;
            result
        })();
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
        control.checkpoint(0)?;
        EvaluationCheckpoints::new(control).finish()
    }

    fn retained_bytes(&self) -> usize {
        size_of::<Self>()
            + self
                .positions
                .as_ref()
                .map_or(0, |p| p.capacity() * size_of::<usize>())
    }
}
