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

use arrow_array::{Array, ArrayRef, BinaryArray, Float64Array, builder::Int64Builder};
use arrow_schema::DataType;
use novarocks_functions::aggregate_scalar::{BinaryResultBuilder, ScalarWork};
pub use novarocks_functions::aggregate_values::approx_distinct_kernel::*;
use novarocks_functions::kernel_control::{
    KernelControlObservation, compile_failure, invalid, invalid_function_argument,
};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::{
    AggregateCallContract, AggregateStateAllocator, AggregateStateMemoryPolicy,
    FunctionBindingRequest, KernelEvaluationControl, KernelFailure, PreparedAggregateKernel,
    SelectedAggregateMergeInput, SelectedAggregateUpdateInput,
};

use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, PureCompileControl};

use std::sync::Arc;

#[derive(Debug)]
pub(crate) struct ApproxDistinctKernel {
    contract: Arc<AggregateCallContract>,
    profile: ApproxProfile,
    arity: u8,
    fixed_precision: Option<u8>,
}

impl ApproxDistinctKernel {
    pub(super) fn prepare(
        contract: Arc<AggregateCallContract>,
        request: FunctionBindingRequest<'_>,
        work: &mut CompileCheckpoints<'_>,
    ) -> Result<Self, KernelFailure> {
        let logical_arity = request.logical_argument_count;
        if !(1..=2).contains(&logical_arity)
            || contract.logical_argument_types().len() != logical_arity
            || request.arguments.len() != logical_arity
        {
            return Err(invalid(
                "approx_distinct requires its exact unordered argument shape",
            ));
        }
        let fixed_precision = precision_for_phase(request, contract.phase()).map_err(invalid)?;
        let value = contract
            .logical_argument_types()
            .next()
            .ok_or_else(|| invalid("approx_distinct requires its installed input profile"))?;
        let profile = ApproxProfile::prepare(value, work)
            .map_err(compile_failure)?
            .ok_or_else(|| invalid("approx_distinct requires its installed input profile"))?;
        let installed_state = contract.merge_state().is_some_and(|state| {
            state.state_format.as_str().split('/').eq([
                "novarocks",
                "approx_distinct",
                profile.state_format(),
            ])
        });
        if !installed_state {
            return Err(invalid(
                "approx_distinct selected state differs from its installed codec",
            ));
        }
        Ok(Self {
            contract,
            profile,
            arity: logical_arity as u8,
            fixed_precision,
        })
    }

    fn phase_precision(&self) -> Result<u8, KernelFailure> {
        self.fixed_precision.ok_or_else(|| {
            invalid("approx_distinct has no fixed precision for merging or emitting state")
        })
    }
}

fn first_precision(arity: u8, fixed: Option<u8>, accuracy: f64) -> Result<u8, KernelFailure> {
    let precision = if arity == 1 {
        DEFAULT_PRECISION
    } else {
        precision_for_accuracy(accuracy).ok_or_else(|| {
            invalid_function_argument("Max standard error must be in [0.0040625, 0.26]")
        })?
    };
    if fixed.is_some_and(|expected| expected != precision) {
        return Err(invalid(
            "approx_distinct runtime accuracy disagrees with its fixed precision",
        ));
    }
    Ok(precision)
}

pub(super) fn observed<T>(
    control: &dyn KernelEvaluationControl,
    f: impl FnOnce(&mut ScalarWork<'_, '_>) -> Result<T, KernelFailure>,
) -> Result<T, KernelFailure> {
    let observation = KernelControlObservation::new(control);
    observation.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(&observation);
    let result = f(&mut ScalarWork::new(Some(&mut work)));
    observation.finish(work.finish_result(result))
}

impl PreparedAggregateKernel for ApproxDistinctKernel {
    type State = ApproxDistinctState;
    type PreparedUpdateBatch<'a> = SelectedAggregateUpdateInput<'a, 'a>;
    type PreparedMergeBatch<'a> = SelectedAggregateMergeInput<'a, 'a>;

    fn contract(&self) -> &Arc<AggregateCallContract> {
        &self.contract
    }

    fn supports_local_stages(&self) -> bool {
        self.fixed_precision.is_some()
            && !self.contract.distinct()
            && self.contract.order_keys().is_empty()
    }
    fn clone_for_local_phase(
        &self,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<Self>, KernelFailure> {
        control
            .checkpoint(CompilePhase::FunctionSpecialization, 0)
            .map_err(novarocks_functions::kernel_control::compile_failure)?;
        self.phase_precision()?;
        Ok(Arc::new(Self {
            contract,
            profile: self.profile.clone(),
            arity: self.arity,
            fixed_precision: self.fixed_precision,
        }))
    }

    fn memory_policy(&self) -> AggregateStateMemoryPolicy {
        AggregateStateMemoryPolicy::AllocationTracked
    }

    fn create_state(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        control.checkpoint(0)?;
        Err(invalid("approx_distinct requires its host state allocator"))
    }

    fn create_state_with_allocator(
        &self,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        observed(control, |work| {
            work.flush()?;
            self.profile.create_state(
                allocator
                    .ok_or_else(|| invalid("approx_distinct requires its host state allocator"))?,
            )
        })
    }

    fn retained_bytes(&self, state: &Self::State) -> usize {
        state.retained_bytes()
    }

    fn prepare_update<'a>(
        &'a self,
        input: Self::PreparedUpdateBatch<'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedUpdateBatch<'a>, KernelFailure> {
        observed(control, |work| {
            work.step()?;
            if !std::ptr::eq(input.contract(), self.contract.as_ref())
                || !self.contract.phase().consumes_logical_arguments()
                || input.logical_arguments().len() != usize::from(self.arity)
                || !input.order_arguments().is_empty()
            {
                return Err(invalid(
                    "approx_distinct update differs from its exact selected call",
                ));
            }
            Ok(input)
        })
    }

    fn update_row<'a>(
        &self,
        state: &mut Self::State,
        input: &Self::PreparedUpdateBatch<'a>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let result = observed(control, |work| {
            if state.is_failed() {
                return Err(KernelFailure::InstanceFailed);
            }
            let row = input
                .selection()
                .row(ordinal)
                .ok_or_else(|| invalid("approx_distinct update ordinal is not selected"))?;
            let arguments = input.logical_arguments();
            let value = arguments[0];
            let array = value.array();
            let index = value.value_row(ordinal, row);
            work.step()?;
            if index >= array.len() {
                return Err(invalid(
                    "approx_distinct selected value address is out of bounds",
                ));
            }
            // UNKNOWN has Arrow's NullArray carrier with no validity
            // bitmap. Its logical rows contribute nothing.
            if state.is_unknown() {
                return if array.data_type() == &DataType::Null {
                    Ok(())
                } else {
                    Err(invalid("approx_distinct UNKNOWN carrier mismatch"))
                };
            }
            if array.is_null(index) {
                return Ok(());
            }
            let accuracy = if let Some(accuracy) = arguments.get(1) {
                let array = accuracy
                    .array()
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| invalid("approx_distinct accuracy requires a DOUBLE carrier"))?;
                let index = accuracy.value_row(ordinal, row);
                if index >= array.len() {
                    return Err(invalid(
                        "approx_distinct accuracy address exceeds its selected array",
                    ));
                }
                if array.is_null(index) {
                    return Ok(());
                }
                array.value(index)
            } else {
                DEFAULT_ACCURACY
            };
            self.profile
                .add_non_null(state, array.as_ref(), index, work, || {
                    first_precision(self.arity, self.fixed_precision, accuracy)
                })
        });
        if result.is_err() {
            state.mark_failed();
        }
        result
    }

    fn prepare_merge<'a>(
        &'a self,
        input: Self::PreparedMergeBatch<'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'a>, KernelFailure> {
        observed(control, |work| {
            work.step()?;
            if !std::ptr::eq(input.contract(), self.contract.as_ref())
                || self.contract.phase().consumes_logical_arguments()
            {
                return Err(invalid(
                    "approx_distinct merge differs from its exact selected state",
                ));
            }
            Ok(input)
        })
    }

    fn merge_row<'a>(
        &self,
        state: &mut Self::State,
        input: &Self::PreparedMergeBatch<'a>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let result = observed(control, |work| {
            let row = input
                .selection()
                .row(ordinal)
                .ok_or_else(|| invalid("approx_distinct merge ordinal is not selected"))?;
            let argument = input.state();
            let array = argument
                .array()
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| {
                    invalid("approx_distinct merge requires its binary state carrier")
                })?;
            let index = argument.value_row(ordinal, row);
            work.step()?;
            if index >= array.len() || array.is_null(index) {
                return Err(invalid(
                    "approx_distinct has no state at the selected merge address",
                ));
            }
            let payload = array.value(index);
            let precision = self.phase_precision()?;
            self.profile
                .merge_state(state, payload, self.arity, precision, work)
        });
        if result.is_err() {
            state.mark_failed();
        }
        result
    }

    fn build_intermediate<'s, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'s Self::State>,
    {
        observed(control, |work| {
            if self.contract.phase().produces_final_result() {
                return Err(invalid(
                    "approx_distinct final phase cannot emit intermediate state",
                ));
            }
            let precision = self.phase_precision()?;
            let mut output = BinaryResultBuilder::new();
            for state in states {
                work.step()?;
                self.profile
                    .encode_state(state, self.arity, precision, &mut output, work)?;
            }
            Ok(Arc::new(output.finish()?) as ArrayRef)
        })
    }

    fn build_final<'s, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'s Self::State>,
    {
        observed(control, |work| {
            if !self.contract.phase().produces_final_result() {
                return Err(invalid(
                    "approx_distinct intermediate phase cannot emit a final result",
                ));
            }
            let mut output = Int64Builder::with_capacity(states.len());
            for state in states {
                work.step()?;
                let result = self.profile.estimate_state(state, work)?;
                output.append_value(result);
            }
            Ok(Arc::new(output.finish()) as ArrayRef)
        })
    }
}

#[cfg(test)]
#[path = "approx_distinct_kernel_tests.rs"]
mod tests;
