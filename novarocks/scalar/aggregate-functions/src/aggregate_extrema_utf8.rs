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

//! Byte extrema with exact published carriers and the original offset merge format.

use super::aggregate_extrema::ExtremaOperation;
use arrow_array::ArrayRef;
use arrow_schema::DataType;
pub use novarocks_functions::aggregate_values::aggregate_extrema_utf8::*;
use novarocks_functions::kernel_control::{internal, invalid};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::*;
use std::sync::Arc;

#[derive(Debug)]
pub(super) struct BytesExtremaKernel {
    pub(super) contract: Arc<AggregateCallContract>,
    pub(super) operation: ExtremaOperation,
}
fn read_array<'a>(
    argument: EvaluatedArgument<'a>,
    declared: &DataType,
    ordinal: usize,
    row: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<SelectedBytes<'a>>, KernelFailure> {
    read_selected_bytes(
        argument.array(),
        argument.value_row(ordinal, row),
        declared,
        work,
    )
}

impl BytesExtremaKernel {
    /// Retain the actual frame winner under the original input source owner.
    /// Compare under the same SQL declaration as ordinary MIN/MAX.
    pub(super) fn window_candidate(
        &self,
        source: &ArrayRef,
        candidate: usize,
        current: Option<usize>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Option<usize>, KernelFailure> {
        if self.window_wins((source, candidate), current.map(|row| (source, row)), work)? {
            Ok(Some(candidate))
        } else {
            Ok(current)
        }
    }

    /// Compare positions that may belong to different input batches.
    pub(super) fn window_wins(
        &self,
        candidate: (&ArrayRef, usize),
        current: Option<(&ArrayRef, usize)>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        let ty = self.contract.final_type();
        let source = byte_source(candidate.0, ty.data_type())?;
        work.step()?;
        let Some(value) = source
            .value(candidate.1)
            .map_err(KernelFailure::from_domain)?
        else {
            return Ok(false);
        };
        let Some((array, row)) = current else {
            return Ok(true);
        };
        let retained = byte_source(array, ty.data_type())?;
        let winner = retained
            .value(row)
            .map_err(KernelFailure::from_domain)?
            .ok_or_else(|| internal("MIN/MAX window retained a NULL winner"))?;
        let order = compare(value, winner, ty, work)?;
        Ok(match self.operation {
            ExtremaOperation::Min => order.is_lt(),
            ExtremaOperation::Max => order.is_gt(),
        })
    }
}

impl PreparedAggregateKernel for BytesExtremaKernel {
    fn supports_local_stages(&self) -> bool {
        true
    }
    fn clone_for_local_phase(
        &self,
        contract: Arc<AggregateCallContract>,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Arc<Self>, KernelFailure> {
        control
            .checkpoint(
                novarocks_scalar_types::CompilePhase::FunctionSpecialization,
                0,
            )
            .map_err(novarocks_functions::kernel_control::compile_failure)?;
        Ok(Arc::new(Self {
            contract,
            operation: self.operation,
        }))
    }
    type State = BytesExtremaState;
    type PreparedUpdateBatch<'batch> = SelectedAggregateUpdateInput<'batch, 'batch>;
    type PreparedMergeBatch<'batch> = SelectedAggregateMergeInput<'batch, 'batch>;
    fn contract(&self) -> &Arc<AggregateCallContract> {
        &self.contract
    }
    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        AggregateStateMemoryPolicy::BoundedRetained {
            max_retained_bytes_per_state: maximum_retained(),
        }
    }
    fn retained_bytes(&self, state: &Self::State) -> usize {
        state.retained_bytes()
    }
    fn create_state(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        observed(control, |work| {
            work.step()?;
            Ok(BytesExtremaState { value: None })
        })
    }
    fn prepare_update<'batch>(
        &'batch self,
        input: Self::PreparedUpdateBatch<'batch>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedUpdateBatch<'batch>, KernelFailure> {
        observed(control, |work| {
            let exact = std::ptr::eq(input.contract(), self.contract.as_ref())
                && self.contract.phase().consumes_logical_arguments()
                && input.logical_arguments().len() == 1
                && input.order_arguments().is_empty();
            work.step()?;
            if !exact {
                return Err(invalid(
                    "Byte MIN/MAX update differs from its exact contract or channels",
                ));
            }
            byte_source(
                input.logical_arguments()[0].array(),
                self.contract.final_type().data_type(),
            )?;
            work.step()?;
            Ok(input)
        })
    }
    fn update_row<'batch>(
        &self,
        state: &mut Self::State,
        input: &Self::PreparedUpdateBatch<'batch>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let new = observed(control, |work| {
            let row = input.selection().row(ordinal);
            work.step()?;
            let row =
                row.ok_or_else(|| invalid("Byte MIN/MAX update ordinal is outside its selection"))?;
            replacement(
                state,
                read_array(
                    input.logical_arguments()[0],
                    self.contract.final_type().data_type(),
                    ordinal,
                    row,
                    work,
                )?,
                self.operation,
                self.contract.final_type(),
                work,
            )
        })?;
        // Only this leaf's successful own scope authorizes the swap. Outer erased
        // post-check refusal poisons its invocation; it is not a rollback claim.
        if let Some(value) = new {
            state.value = Some(value);
        }
        Ok(())
    }
    fn prepare_merge<'batch>(
        &'batch self,
        input: Self::PreparedMergeBatch<'batch>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'batch>, KernelFailure> {
        observed(control, |work| {
            let exact = std::ptr::eq(input.contract(), self.contract.as_ref())
                && !self.contract.phase().consumes_logical_arguments();
            work.step()?;
            if !exact {
                return Err(invalid(
                    "Byte MIN/MAX merge differs from its exact contract or phase",
                ));
            }
            byte_source(
                input.state().array(),
                self.contract.intermediate_type().data_type(),
            )?;
            work.step()?;
            Ok(input)
        })
    }
    fn merge_row<'batch>(
        &self,
        state: &mut Self::State,
        input: &Self::PreparedMergeBatch<'batch>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let new = observed(control, |work| {
            let row = input.selection().row(ordinal);
            work.step()?;
            let row =
                row.ok_or_else(|| invalid("Byte MIN/MAX merge ordinal is outside its selection"))?;
            replacement(
                state,
                read_array(
                    input.state(),
                    self.contract.intermediate_type().data_type(),
                    ordinal,
                    row,
                    work,
                )?,
                self.operation,
                self.contract.final_type(),
                work,
            )
        })?;
        if let Some(value) = new {
            state.value = Some(value);
        }
        Ok(())
    }
    fn build_intermediate<'state, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'state Self::State>,
    {
        build(
            self.contract.intermediate_type().data_type(),
            states,
            None,
            control,
        )
    }
    fn build_final<'state, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'state Self::State>,
    {
        build(
            self.contract.final_type().data_type(),
            states,
            None,
            control,
        )
    }
    fn build_final_evaluation_with_context<'state, I>(
        &self,
        states: I,
        context: &AggregateEmissionContext<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, EvaluationFailure>
    where
        I: ExactSizeIterator<Item = &'state Self::State> + Clone,
    {
        build(
            self.contract.final_type().data_type(),
            states,
            context.allocator(),
            control,
        )
        .map_err(Into::into)
    }
}

#[cfg(test)]
#[path = "aggregate_extrema_utf8_tests.rs"]
mod tests;
