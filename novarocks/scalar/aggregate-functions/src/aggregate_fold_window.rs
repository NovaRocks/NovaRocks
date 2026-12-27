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
//! Fold retained segments in their original order. A cursor preserves
//! DISTINCT keys across appends and clears them with the state on rebuild.

use allocator_api2::vec::Vec as HostVec;
use arrow_array::ArrayRef;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::kernel_control::{KernelControlObservation, compile_failure, invalid};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::opaque_memory::{OpaqueReservation, OpaqueRetainedCharge};
use novarocks_functions::position_order::scratch;
use novarocks_functions::*;
use novarocks_scalar_types::{CompilePhase, PureCompileControl};
use std::sync::Arc;

pub(super) fn observed<T>(
    original: &dyn KernelEvaluationControl,
    f: impl FnOnce(
        &mut EvaluationCheckpoints<'_>,
        &dyn KernelEvaluationControl,
    ) -> Result<T, KernelFailure>,
) -> Result<T, KernelFailure> {
    let control = KernelControlObservation::new(original);
    control.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(&control);
    let result = f(&mut work, &control);
    let result = work.finish_result(result);
    control.finish(result)
}

pub(super) trait FoldWindow: PreparedAggregateKernel {
    type Output: Copy + Send + Sync;
    fn reset(
        &self,
        state: &mut Self::State,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure>;
    fn accumulate(
        &self,
        state: &mut Self::State,
        update: &Self::PreparedUpdateBatch<'_>,
        row: usize,
        work: &mut EvaluationCheckpoints<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure>;
    fn output(&self, state: &Self::State) -> Self::Output;
    fn binary_bytes(&self, _value: Self::Output) -> Option<usize> {
        None
    }
    fn emit_window(
        &self,
        values: impl ExactSizeIterator<Item = Self::Output>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<ArrayRef, KernelFailure>;
}

#[derive(Debug)]
struct Window<K> {
    kernel: Arc<K>,
    contract: Arc<WindowCallContract>,
}

pub(super) fn prepare_window<K: FoldWindow>(
    kernel: Arc<K>,
    contract: Arc<WindowCallContract>,
    control: &dyn PureCompileControl,
) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
    control
        .checkpoint(CompilePhase::FunctionSpecialization, 0)
        .map_err(compile_failure)?;
    if !contract
        .aggregate()
        .is_some_and(|source| Arc::ptr_eq(source, kernel.contract()))
        || kernel.contract().phase() != AggregateKernelPhase::Single
        || contract.options().ignore_nulls()
    {
        return Err(invalid("aggregate window requires its exact Single call"));
    }
    Ok(Arc::new(Window { kernel, contract }))
}

struct Partition<K: FoldWindow> {
    owner: Arc<Window<K>>,
    values: HostVec<K::Output, HostAggregateAllocator>,
    body: OpaqueReservation,
    closed: bool,
}

struct RunningFold<K: FoldWindow> {
    kernel: Arc<K>,
    state: K::State,
}

impl<K: FoldWindow> WindowAccumulator for RunningFold<K> {
    fn reset(
        &mut self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), WindowEvaluationFailure> {
        observed(control, |work, _| self.kernel.reset(&mut self.state, work))?;
        Ok(())
    }
    fn add(
        &mut self,
        input: &dyn WindowInputView,
        position: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), WindowEvaluationFailure> {
        super::aggregate_window_adapter::stream::with_update(
            self.kernel.as_ref(),
            input,
            position,
            control,
            |update| self.kernel.update_row(&mut self.state, update, 0, control),
        )?;
        Ok(())
    }
    fn finish(
        &mut self,
        _: &dyn WindowInputView,
        _: WindowRow,
        control: &dyn KernelEvaluationControl,
    ) -> Result<WindowRowResult, WindowEvaluationFailure> {
        let value = self.kernel.output(&self.state);
        let array = observed(control, |work, _| {
            self.kernel.emit_window(std::iter::once(value), work)
        })?;
        Ok(WindowRowResult::Value(array))
    }
}

impl<K: FoldWindow> PreparedWindowKernel for Window<K> {
    fn start_stream(
        self: Arc<Self>,
        _: WindowInvocationContext,
        class: WindowClass,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowRowCursor>, WindowEvaluationFailure> {
        let state = self
            .kernel
            .create_state_with_allocator(Some(host.clone()), control)?;
        Ok(super::aggregate_window_adapter::stream::Fold::boxed(
            RunningFold {
                kernel: self.kernel.clone(),
                state,
            },
            self.as_ref(),
            class,
            host,
        )?)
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

    fn partition_retention(&self, _: usize) -> Result<WindowPartitionRetention, KernelFailure> {
        Ok(WindowPartitionRetention::AllocationTracked)
    }
    fn partition_retained_upper_bound(&self, _: usize) -> Result<usize, KernelFailure> {
        Err(invalid("aggregate window requires a host allocator"))
    }
    fn supports_owned_partition(&self) -> bool {
        true
    }
    fn begin_partition<'input>(
        self: Arc<Self>,
        _: WindowPartitionInput<'input>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition + 'input>, KernelFailure> {
        control.checkpoint(0)?;
        Err(invalid("aggregate window requires a host allocator"))
    }
    fn begin_owned_partition_evaluated(
        self: Arc<Self>,
        input: WindowPartitionInput<'_>,
        _: WindowInvocationContext,
        allocator: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition>, WindowEvaluationFailure> {
        Ok(self.fold(input, allocator, control)?)
    }
    fn begin_partition_evaluated<'input>(
        self: Arc<Self>,
        input: WindowPartitionInput<'input>,
        _: WindowInvocationContext,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition + 'input>, WindowEvaluationFailure> {
        let allocator =
            allocator.ok_or_else(|| invalid("aggregate window requires a host allocator"))?;
        Ok(self.fold(input, allocator, control)?)
    }
}

impl<K: FoldWindow> Window<K> {
    fn fold(
        self: Arc<Self>,
        input: WindowPartitionInput<'_>,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn WindowKernelPartition>, KernelFailure> {
        observed(control, |work, control| {
            let full = input.full_input();
            if !std::ptr::eq(full.contract(), self.contract.as_ref()) {
                return Err(invalid(
                    "aggregate window input differs from its checked partition",
                ));
            }
            let rows = full.partition_rows();
            let update = SelectedAggregateUpdateInput::try_new(
                self.kernel.contract(),
                Selection::all(rows),
                full.logical_arguments(),
                &[],
                control,
            )?;
            let update = self.kernel.prepare_update(update, control)?;
            let allocator = HostAggregateAllocator::try_new_with_journal(host.clone())?;
            let body = OpaqueRetainedCharge::try_new(host.clone())?
                .reserve_operation(size_of::<Partition<K>>())?;
            let mut values = scratch(rows, &allocator)?;
            let mut state = self
                .kernel
                .create_state_with_allocator(Some(host), control)?;
            let mut previous = None;
            for frame in input.retained_frames() {
                let start = match super::aggregate_window_adapter::append_from(previous, frame) {
                    Some(end) => end,
                    None => {
                        if previous.is_some() {
                            self.kernel.reset(&mut state, work)?;
                        }
                        frame.raw().start
                    }
                };
                for segment in frame.segments() {
                    for row in segment.start.max(start)..segment.end {
                        self.kernel
                            .accumulate(&mut state, &update, row, work, control)?;
                    }
                }
                values.push(self.kernel.output(&state));
                previous = Some(frame);
                work.step()?;
            }
            Ok(Box::new(Partition {
                owner: self.clone(),
                values,
                body,
                closed: false,
            }) as Box<dyn WindowKernelPartition>)
        })
    }
}

impl<K: FoldWindow> WindowKernelPartition for Partition<K> {
    fn visit_output_row_offsets(
        &self,
        row: usize,
        visit: &mut dyn FnMut(usize, usize) -> Result<(), KernelFailure>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        control.checkpoint(1)?;
        let value = self
            .values
            .get(row)
            .ok_or_else(|| invalid("aggregate window offset outside partition"))?;
        if let Some(bytes) = self.owner.kernel.binary_bytes(*value) {
            visit(0, bytes)?;
        }
        Ok(())
    }
    fn evaluate<'a>(
        &mut self,
        selection: Selection<'a>,
        row_capacity: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        if self.closed {
            return Err(KernelFailure::InstanceFailed);
        }
        let result = observed(control, |work, _| {
            if selection.batch_rows() != self.values.len() || selection.len() > row_capacity {
                return Err(invalid(
                    "aggregate window output differs from partition or row grant",
                ));
            }
            let values = self
                .owner
                .kernel
                .emit_window(selection.iter().map(|row| self.values[row]), work)?;
            SelectedValues::try_new_observed(
                selection,
                self.owner.contract.result_type().data_type(),
                values,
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
        control.checkpoint(0)
    }
    fn retained_bytes(&self) -> usize {
        self.body.remaining_bytes()
            + self.values.allocator().metadata_bytes()
            + self.values.capacity() * size_of::<K::Output>()
    }
}
