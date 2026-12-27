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

//! FIRST_VALUE, LAST_VALUE and NTH_VALUE selection from the original complete frame table.
//! Input/geometry and immutable contract backing remain under their host owners.

use arrow_array::{Array, ArrayRef, Int64Array, UInt64Array};
use novarocks_functions::kernel_control::{internal, invalid, invalid_function_argument};
use novarocks_functions::kernel_input::{EvaluationCheckpoints, logical_is_null};
use novarocks_functions::{
    KernelEvaluationControl, KernelFailure, PreparedWindowKernel, SelectedValues, Selection,
    WindowCallContract, WindowFrameRows, WindowKernelPartition, WindowPartitionInput,
};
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
    addresses: Box<[Option<u64>]>,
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

fn frame_addresses(
    input: WindowPartitionInput<'_>,
    work: &mut EvaluationCheckpoints<'_>,
    mut select: impl FnMut(usize, WindowFrameRows) -> Result<Option<usize>, KernelFailure>,
) -> Result<Vec<Option<u64>>, KernelFailure> {
    let source = input.full_input().logical_arguments()[0];
    let frames = input.retained_frames();
    let mut addresses = reserve(frames.len(), work)?;
    for (row, frame) in frames.enumerate() {
        // An empty original frame takes precedence over an invalid offset.
        let target = if frame.raw().start == frame.raw().end {
            None
        } else {
            select(row, frame)?
        };
        let address = target
            .map(|row| u64::try_from(source.value_row(row, row)))
            .transpose()
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        addresses.push(address);
        work.step()?;
    }
    Ok(addresses)
}

fn edge_addresses(
    input: WindowPartitionInput<'_>,
    first: bool,
    ignore: bool,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Vec<Option<u64>>, KernelFailure> {
    let rows = input.full_input().partition_rows();
    let source = input.full_input().logical_arguments()[0];
    // Scan from the opposite edge to carry the nearest non-NULL row.
    let mut nearest = Vec::new();
    if ignore {
        nearest = reserve(rows, work)?;
        let mut found = None;
        for step in 0..rows {
            let row = if first { rows - 1 - step } else { step };
            if !logical_is_null(source.array().as_ref(), source.value_row(row, row), 1, work)? {
                found = Some(row);
            }
            nearest.push(found);
            work.step()?;
        }
    }
    frame_addresses(input, work, |_, frame| {
        let mut segments = frame.segments();
        Ok(match (first, ignore) {
            (true, false) => segments.next().map(|s| s.start),
            (false, false) => segments.next_back().map(|s| s.end - 1),
            (true, true) => {
                segments.find_map(|s| nearest[rows - 1 - s.start].filter(|row| *row < s.end))
            }
            (false, true) => segments
                .rev()
                .find_map(|s| nearest[s.end - 1].filter(|row| *row >= s.start)),
        })
    })
}

fn nth_addresses(
    input: WindowPartitionInput<'_>,
    ignore: bool,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Vec<Option<u64>>, KernelFailure> {
    let arguments = input.full_input().logical_arguments();
    let source = arguments[0];
    let offset = arguments[1];
    let offsets = offset
        .array()
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| invalid("NTH_VALUE offset requires its selected BIGINT carrier"))?;
    // Partition-local rows stay in frame order. The temporary index is released
    // before preflighting the take, leaving only output addresses in the partition.
    let mut positions = Vec::new();
    if ignore {
        let rows = input.full_input().partition_rows();
        positions = reserve(rows, work)?;
        for row in 0..rows {
            if !logical_is_null(source.array().as_ref(), source.value_row(row, row), 1, work)? {
                positions.push(row);
            }
            work.step()?;
        }
    }
    frame_addresses(input, work, |row, frame| {
        let address = offset.value_row(row, row);
        if offsets.is_null(address) {
            return Ok(None);
        }
        let n = offsets.value(address);
        if n < 1 {
            return Err(invalid_function_argument("Offset must be at least 1"));
        }
        let Ok(mut index) = usize::try_from(n - 1) else {
            return Ok(None);
        };
        // Each segment contributes its retained length, or the length of
        // the corresponding slice in the ordered non-NULL index.
        for segment in frame.segments() {
            if ignore {
                let first = positions.partition_point(|position| *position < segment.start);
                let end = positions.partition_point(|position| *position < segment.end);
                if let Some(&row) = positions[first..end].get(index) {
                    return Ok(Some(row));
                }
                index -= end - first;
            } else {
                let len = segment.end - segment.start;
                if index < len {
                    return Ok(Some(segment.start + index));
                }
                index -= len;
            }
        }
        Ok(None)
    })
}

impl PreparedWindowKernel for PreparedValue {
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
        let heap = Layout::array::<Option<u64>>(rows)
            .map_err(|_| KernelFailure::ResourceExhausted)?
            .size();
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
            let ignore = self.contract.options().ignore_nulls();
            let addresses = match self.operation {
                ValueOperation::Nth => nth_addresses(input, ignore, &mut work)?,
                ValueOperation::First | ValueOperation::Last => {
                    let first = self.operation == ValueOperation::First;
                    edge_addresses(input, first, ignore, &mut work)?
                }
            };
            // Complete setup, including format/extent refusal, precedes any
            // output demand. This creates no hidden full-partition value array.
            copy_plan(source, &addresses, &mut work)?;
            work.flush()?;
            let addresses = addresses.into_boxed_slice();
            work.flush()?;
            let partition = Box::new(ValuePartition {
                prepared: self,
                input,
                addresses,
                closed: false,
            }) as Box<dyn WindowKernelPartition>;
            work.flush()?;
            Ok(partition)
        })();
        work.finish_result(result)
    }
}

impl WindowKernelPartition for ValuePartition<'_> {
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
                let shape = selection.batch_rows() == self.addresses.len()
                    && selection.len() <= row_capacity;
                work.step()?;
                if !shape {
                    return Err(invalid(
                        "window value output differs from its partition or host row grant",
                    ));
                }
                let mut indices = reserve::<Option<u64>>(selection.len(), &mut work)?;
                for row in selection.iter() {
                    indices.push(self.addresses[row]);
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
        size_of::<Self>() + self.addresses.len() * size_of::<Option<u64>>()
    }
}
