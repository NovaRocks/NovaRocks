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
//! Consume the operator's actual frame boundaries. Only final 64-bit values
//! survive setup. DISTINCT keys and any typed hash scratch die with the fold.

use super::*;
use allocator_api2::vec::Vec as HostVec;
use novarocks_functions::opaque_memory::{OpaqueReservation, OpaqueRetainedCharge};
use novarocks_functions::position_order::scratch;
use novarocks_scalar_types::WindowFrameExclusion;

#[derive(Debug)]
struct Window {
    kernel: Arc<BitwiseKernel>,
    contract: Arc<WindowCallContract>,
}

pub(crate) fn prepare_window(
    kernel: Arc<BitwiseKernel>,
    contract: Arc<WindowCallContract>,
    control: &dyn PureCompileControl,
) -> Result<Arc<dyn PreparedWindowKernel>, KernelFailure> {
    control
        .checkpoint(CompilePhase::FunctionSpecialization, 0)
        .map_err(compile_failure)?;
    if !contract
        .aggregate()
        .is_some_and(|source| Arc::ptr_eq(source, kernel.contract()))
        || kernel.contract.phase() != AggregateKernelPhase::Single
        || contract.options().ignore_nulls()
        || contract
            .options()
            .frame()
            .is_some_and(|frame| frame.exclusion != WindowFrameExclusion::NoOthers)
    {
        return Err(invalid(
            "bitwise window requires its exact Single call and contiguous frames",
        ));
    }
    Ok(Arc::new(Window { kernel, contract }))
}

struct Partition {
    owner: Arc<Window>,
    values: HostVec<Option<u64>, HostAggregateAllocator>,
    body: OpaqueReservation,
    closed: bool,
}

impl PreparedWindowKernel for Window {
    fn contract(&self) -> &Arc<WindowCallContract> {
        &self.contract
    }

    fn partition_retention(&self, _: usize) -> Result<WindowPartitionRetention, KernelFailure> {
        Ok(WindowPartitionRetention::AllocationTracked)
    }
    fn partition_retained_upper_bound(&self, _: usize) -> Result<usize, KernelFailure> {
        Err(invalid("bitwise window requires a host allocator"))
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
        Err(invalid("bitwise window requires a host allocator"))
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
            allocator.ok_or_else(|| invalid("bitwise window requires a host allocator"))?;
        Ok(self.fold(input, allocator, control)?)
    }
}

impl Window {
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
                    "bitwise window input differs from its checked partition",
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
            let arg = &update.input.logical_arguments()[0];
            let allocator = HostAggregateAllocator::try_new_with_journal(host.clone())?;
            let body = OpaqueRetainedCharge::try_new(host.clone())?
                .reserve_operation(size_of::<Partition>())?;
            let mut values = scratch(rows, &allocator)?;
            let mut state = self
                .kernel
                .create_state_with_allocator(Some(host), control)?;
            let mut seen = WindowRowRange { start: 0, end: 0 };
            for &frame in input.frames() {
                // Extend cumulative and peer frames without re-reading old rows.
                // A changed lower bound invalidates even keys previously skipped.
                if frame.start != seen.start || frame.end < seen.end {
                    state.value = None;
                    if let Some(keys) = &mut state.keys {
                        keys.clear(work)?;
                    }
                    seen.end = frame.start;
                }
                for row in seen.end..frame.end {
                    self.kernel.contribute(
                        &mut state,
                        &update,
                        arg.value_row(row, row),
                        work,
                        control,
                    )?;
                }
                values.push(state.value);
                seen = frame;
                work.step()?;
            }
            Ok(Box::new(Partition {
                owner: self,
                values,
                body,
                closed: false,
            }) as Box<dyn WindowKernelPartition>)
        })
    }
}

impl WindowKernelPartition for Partition {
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
            .ok_or_else(|| invalid("bitwise window offset outside partition"))?;
        if self.owner.kernel.operation.is_checksum() {
            visit(0, if value.is_some() { 8 } else { 0 })?;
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
                    "bitwise window output differs from partition or row grant",
                ));
            }
            let values = self.owner.kernel.operation.emit(
                selection.iter().map(|row| self.values[row]),
                selection.len(),
                true,
                work,
            )?;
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
            + self.values.capacity() * size_of::<Option<u64>>()
    }
}
