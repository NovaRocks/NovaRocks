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

//! NTILE uses the closed partition length and the current logical row.
//! Geometry and input backing stay borrowed under their original host owners.

use arrow_array::{ArrayRef, Int64Array};
use novarocks_functions::kernel_control::{internal, invalid};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::opaque_memory::OpaqueReservation;
use novarocks_functions::{
    AggregateStateAllocator, KernelEvaluationControl, KernelFailure, PreparedWindowKernel,
    SelectedValues, Selection, WindowArgument, WindowCallContract, WindowClass,
    WindowEvaluationFailure, WindowHistory, WindowInputView, WindowInvocationContext,
    WindowKernelPartition, WindowPartitionInput, WindowProgress, WindowRow, WindowRowCursor,
    WindowRowResult, WindowWork,
};
use std::{alloc::Layout, sync::Arc};

#[derive(Debug)]
pub(super) struct PreparedNtile {
    pub(super) contract: Arc<WindowCallContract>,
    pub(super) buckets: i64,
}

struct NtilePartition<'a> {
    prepared: Arc<PreparedNtile>,
    input: WindowPartitionInput<'a>,
    sizes: (i64, i64, i64, i64),
    closed: bool,
}

fn output_capacity(rows: usize) -> Result<(), KernelFailure> {
    Layout::array::<i64>(rows).map_err(|_| KernelFailure::ResourceExhausted)?;
    Ok(())
}

/// Preserve compute_ntile's quotient/remainder algorithm, not floor(pos*b/n).
/// Checked setup refuses an unrepresentable complete partition operationally;
/// it never invents a wrapping bucket ID or a scalar row error.
fn partition_sizes(rows: usize, buckets: i64) -> Result<(i64, i64, i64, i64), KernelFailure> {
    if buckets <= 0 {
        return Err(invalid("ntile buckets must be positive"));
    }
    let rows = i64::try_from(rows).map_err(|_| KernelFailure::ResourceExhausted)?;
    let small = rows / buckets;
    let large = small
        .checked_add(1)
        .ok_or(KernelFailure::ResourceExhausted)?;
    let large_buckets = rows % buckets;
    let large_rows = large_buckets
        .checked_mul(large)
        .ok_or(KernelFailure::ResourceExhausted)?;
    Ok((small, large, large_buckets, large_rows))
}

fn bucket(
    row: usize,
    (small, large, large_buckets, large_rows): (i64, i64, i64, i64),
) -> Result<i64, KernelFailure> {
    let position = i64::try_from(row).map_err(|_| KernelFailure::ResourceExhausted)?;
    if position < large_rows {
        return Ok(position / large + 1);
    }
    // When buckets exceed rows, all positions are in the large region.
    if small == 0 {
        return Err(internal(
            "ntile selected row escaped its complete partition",
        ));
    }
    Ok((position - large_rows) / small + large_buckets + 1)
}

struct NtileCursor {
    buckets: i64,
    sizes: Option<(i64, i64, i64, i64)>,
    _body: OpaqueReservation,
}

impl WindowRowCursor for NtileCursor {
    fn advance(
        &mut self,
        input: &dyn WindowInputView,
        row: WindowRow,
        _: &mut WindowWork<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowProgress<WindowRowResult>, WindowEvaluationFailure> {
        control.checkpoint(1)?;
        let sizes = match self.sizes {
            Some(sizes) => sizes,
            None => *self
                .sizes
                .insert(partition_sizes(input.rows(), self.buckets)?),
        };
        Ok(WindowProgress::Complete(WindowRowResult::Int64(bucket(
            row.position,
            sizes,
        )?)))
    }

    fn history(&self, _: WindowArgument) -> WindowHistory {
        WindowHistory::default()
    }
}

impl PreparedWindowKernel for PreparedNtile {
    fn start_stream(
        self: Arc<Self>,
        _: WindowInvocationContext,
        _: WindowClass,
        allocator: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowRowCursor>, WindowEvaluationFailure> {
        control.checkpoint(0)?;
        Ok(Box::new(NtileCursor {
            _body: crate::window_selection::reserve_body::<NtileCursor>(allocator)?,
            buckets: self.buckets,
            sizes: None,
        }))
    }

    fn contract(&self) -> &Arc<WindowCallContract> {
        &self.contract
    }
    fn partition_retained_upper_bound(&self, _: usize) -> Result<usize, KernelFailure> {
        Ok(size_of::<NtilePartition<'_>>())
    }
    fn begin_partition<'a>(
        self: Arc<Self>,
        input: WindowPartitionInput<'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition + 'a>, KernelFailure> {
        control.checkpoint(0)?;
        let mut work = EvaluationCheckpoints::new(control);
        let result = (|| {
            let same = std::ptr::eq(input.full_input().contract(), self.contract.as_ref());
            work.step()?;
            if !same {
                return Err(invalid(
                    "ntile partition differs from its original prepared contract",
                ));
            }
            // Original geometry/input checking is already complete. Setup performs
            // only this actual required length/arithmetic check even for no output.
            let sizes = partition_sizes(input.full_input().partition_rows(), self.buckets)?;
            work.step()?;
            work.flush()?;
            let partition = Box::new(NtilePartition {
                prepared: self,
                input,
                sizes,
                closed: false,
            }) as Box<dyn WindowKernelPartition>;
            work.flush()?;
            Ok(partition)
        })();
        if result.as_ref().is_err_and(KernelFailure::is_interruption) {
            return result;
        }
        work.finish()?;
        result
    }
}

impl WindowKernelPartition for NtilePartition<'_> {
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
                        "ntile output differs from its partition or host row grant",
                    ));
                }
                output_capacity(selection.len())?;
                work.flush()?;
                let mut values = Vec::new();
                values
                    .try_reserve_exact(selection.len())
                    .map_err(|_| KernelFailure::ResourceExhausted)?;
                work.flush()?;
                for row in selection.iter() {
                    values.push(bucket(row, self.sizes)?);
                    work.step()?;
                }
                work.flush()?;
                let array = Arc::new(Int64Array::new(values.into(), None)) as ArrayRef;
                work.flush()?;
                SelectedValues::try_new_observed::<KernelFailure>(
                    selection,
                    self.prepared.contract.result_type().data_type(),
                    array,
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
    }
}

#[cfg(test)]
#[path = "window_ntile_tests.rs"]
mod tests;
