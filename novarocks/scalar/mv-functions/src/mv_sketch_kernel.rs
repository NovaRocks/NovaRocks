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
//! Bounded exchange and readback of exact Trino sketch payloads.

use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float64Array, Int64Array, StructArray,
    builder::BooleanBuilder,
};
use novarocks_functions::aggregate_scalar::BinaryResultBuilder;
use novarocks_functions::kernel_control::{compile_failure, internal, invalid};
use novarocks_functions::*;
use novarocks_scalar_types::{CompilePhase, PureCompileControl};
use std::sync::Arc;

#[derive(Clone, Debug)]
pub(crate) struct MvSketchBuild {
    pub(super) contract: Arc<AggregateCallContract>,
    pub(super) program: AggregateSketchProgram,
    pub(super) variant: MvSketchKernel,
    pub(super) accuracy: Option<u64>,
}

fn maintenance_failure(error: AggregateMaintenanceError) -> KernelFailure {
    match error {
        AggregateMaintenanceError::Kernel(source) => source,
        AggregateMaintenanceError::Inconsistent(source) => KernelFailure::from_domain(source),
    }
}

fn input_payload(
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    row: usize,
) -> Result<&[u8], KernelFailure> {
    let index = argument.value_row(ordinal, row);
    payload_at(argument.array(), index)
}

fn payload_at(array: &ArrayRef, index: usize) -> Result<&[u8], KernelFailure> {
    optional_payload_at(array, index)?
        .ok_or_else(|| KernelFailure::from_domain(AggregateStateInconsistency::IncompatibleSketch))
}

fn optional_payload_at(array: &ArrayRef, index: usize) -> Result<Option<&[u8]>, KernelFailure> {
    let array = array
        .as_any()
        .downcast_ref::<BinaryViewArray>()
        .filter(|array| index < array.len())
        .ok_or_else(|| {
            KernelFailure::from_domain(AggregateStateInconsistency::IncompatibleSketch)
        })?;
    Ok((!array.is_null(index)).then(|| array.value(index)))
}

fn finish_payloads(output: &mut BinaryResultBuilder) -> Result<ArrayRef, KernelFailure> {
    // The ordinary encoder appends into checked 32-bit Binary offsets.
    // Arrow reuses those payload bytes as the backing buffer for long views.
    let encoded = output.finish()?;
    Ok(Arc::new(BinaryViewArray::from(&encoded)))
}

fn verify_accuracy(
    arguments: &[EvaluatedArgument<'_>],
    argument: usize,
    expected: Option<u64>,
    ordinal: usize,
    row: usize,
) -> Result<(), KernelFailure> {
    let Some(expected) = expected else {
        return Ok(());
    };
    let actual = arguments.get(argument).and_then(|argument| {
        let index = argument.value_row(ordinal, row);
        argument
            .array()
            .as_any()
            .downcast_ref::<Float64Array>()
            .filter(|array| index < array.len() && !array.is_null(index))
            .map(|array| array.value(index).to_bits())
    });
    if actual != Some(expected) {
        return Err(invalid(
            "MV sketch accuracy differs from its selected fixed constant",
        ));
    }
    Ok(())
}

impl MvSketchBuild {
    fn emit<'state, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'state AggregateSketchState>,
    {
        control.checkpoint(0)?;
        let mut output = BinaryResultBuilder::new();
        if self.variant == MvSketchKernel::TrinoDelta {
            let arrow_schema::DataType::Struct(fields) = self.contract.final_type().data_type()
            else {
                return Err(internal("MV signed sketch lost its exact receipt layout"));
            };
            let mut retractions = BooleanBuilder::with_capacity(states.len());
            for state in states {
                retractions.append_value(
                    state
                        .append_signed_insertions(&mut output, control)
                        .map_err(maintenance_failure)?,
                );
            }
            control.checkpoint(0)?;
            let result = StructArray::try_new(
                fields.clone(),
                vec![
                    finish_payloads(&mut output)?,
                    Arc::new(retractions.finish()),
                ],
                None,
            )
            .map_err(|_| internal("MV signed sketch emitted a foreign receipt layout"))?;
            return Ok(Arc::new(result));
        }
        for state in states {
            state
                .append_encoded(&mut output, control)
                .map_err(maintenance_failure)?;
        }
        control.checkpoint(0)?;
        finish_payloads(&mut output)
    }
}

impl PreparedAggregateKernel for MvSketchBuild {
    type State = AggregateSketchState;
    type PreparedUpdateBatch<'a> = SelectedAggregateUpdateInput<'a, 'a>;
    type PreparedMergeBatch<'a> = SelectedAggregateMergeInput<'a, 'a>;

    fn contract(&self) -> &Arc<AggregateCallContract> {
        &self.contract
    }

    fn supports_local_stages(&self) -> bool {
        true
    }

    fn clone_for_local_phase(
        &self,
        contract: Arc<AggregateCallContract>,
        control: &dyn PureCompileControl,
    ) -> Result<Arc<Self>, KernelFailure> {
        control
            .checkpoint(CompilePhase::FunctionSpecialization, 1)
            .map_err(compile_failure)?;
        Ok(Arc::new(Self {
            contract,
            ..self.clone()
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
        Err(invalid("MV sketch requires its actual host allocator"))
    }

    fn create_state_with_allocator(
        &self,
        allocator: Option<Arc<dyn AggregateStateAllocator>>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::State, KernelFailure> {
        let allocator =
            allocator.ok_or_else(|| invalid("MV sketch requires its actual host allocator"))?;
        self.program
            .create_state(allocator, None, control)
            .map_err(maintenance_failure)
    }

    fn retained_bytes(&self, state: &Self::State) -> usize {
        state.retained_bytes()
    }

    fn prepare_update<'a>(
        &'a self,
        input: Self::PreparedUpdateBatch<'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedUpdateBatch<'a>, KernelFailure> {
        control.checkpoint(1)?;
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || !self.contract.phase().consumes_logical_arguments()
            || input.logical_arguments().len() != self.contract.call().logical_argument_count()
            || !input.order_arguments().is_empty()
        {
            return Err(invalid("MV sketch update differs from its selected call"));
        }
        Ok(input)
    }

    fn update_row<'a>(
        &self,
        state: &mut Self::State,
        input: &Self::PreparedUpdateBatch<'a>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        control.checkpoint(1)?;
        let row = input
            .selection()
            .row(ordinal)
            .ok_or_else(|| invalid("MV sketch update row was not selected"))?;
        let arguments = input.logical_arguments();
        if self.variant == MvSketchKernel::TrinoUnion {
            verify_accuracy(arguments, 2, self.accuracy, ordinal, row)?;
            return state
                .merge_insertions(input_payload(arguments[0], ordinal, row)?, control)
                .map_err(maintenance_failure);
        }
        let weight = if self.variant == MvSketchKernel::TrinoDelta {
            let weight = arguments
                .last()
                .ok_or_else(|| invalid("MV signed sketch lacks its weight"))?;
            let index = weight.value_row(ordinal, row);
            weight
                .array()
                .as_any()
                .downcast_ref::<Int64Array>()
                .filter(|array| index < array.len() && !array.is_null(index))
                .map(|array| array.value(index))
                .ok_or_else(|| invalid("MV signed sketch weight is not a required BIGINT"))?
        } else {
            1
        };
        if weight == 0 {
            return Ok(());
        }
        let source = arguments[0];
        let value =
            AggregateMaintenanceValue::try_new(source.array(), source.value_row(ordinal, row))?;
        if value.array().data_type() != &arrow_schema::DataType::Null
            && !value.array().is_null(value.row())
        {
            verify_accuracy(arguments, 1, self.accuracy, ordinal, row)?;
        }
        state
            .add(value, weight, control)
            .map_err(maintenance_failure)
    }

    fn prepare_merge<'a>(
        &'a self,
        input: Self::PreparedMergeBatch<'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self::PreparedMergeBatch<'a>, KernelFailure> {
        control.checkpoint(1)?;
        if !std::ptr::eq(input.contract(), self.contract.as_ref())
            || self.contract.phase().consumes_logical_arguments()
        {
            return Err(invalid(
                "MV sketch merge differs from its selected exchange",
            ));
        }
        Ok(input)
    }

    fn merge_row<'a>(
        &self,
        state: &mut Self::State,
        input: &Self::PreparedMergeBatch<'a>,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        control.checkpoint(1)?;
        let row = input
            .selection()
            .row(ordinal)
            .ok_or_else(|| invalid("MV sketch merge row was not selected"))?;
        let argument = input.state();
        if self.variant == MvSketchKernel::TrinoDelta {
            let (positive, repair) = signed_payload(argument, ordinal, row)?;
            state
                .merge_signed_insertions(positive, repair, control)
                .map_err(maintenance_failure)
        } else {
            state
                .merge_insertions(input_payload(argument, ordinal, row)?, control)
                .map_err(maintenance_failure)
        }
    }

    fn build_intermediate<'s, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'s Self::State>,
    {
        if self.contract.phase().produces_final_result() {
            return Err(invalid(
                "MV sketch final phase cannot emit intermediate exchange",
            ));
        }
        self.emit(states, control)
    }

    fn build_final<'s, I>(
        &self,
        states: I,
        control: &dyn KernelEvaluationControl,
    ) -> Result<ArrayRef, KernelFailure>
    where
        I: ExactSizeIterator<Item = &'s Self::State>,
    {
        if !self.contract.phase().produces_final_result() {
            return Err(invalid(
                "MV sketch intermediate phase cannot emit durable state",
            ));
        }
        self.emit(states, control)
    }
}

fn signed_payload(
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    row: usize,
) -> Result<(&[u8], bool), KernelFailure> {
    let index = argument.value_row(ordinal, row);
    let bad = || KernelFailure::from_domain(AggregateStateInconsistency::IncompatibleSketch);
    let lanes = argument
        .array()
        .as_any()
        .downcast_ref::<StructArray>()
        .filter(|array| index < array.len() && !array.is_null(index) && array.num_columns() == 2)
        .ok_or_else(bad)?;
    let positive = payload_at(lanes.column(0), index)?;
    let repair = lanes
        .column(1)
        .as_any()
        .downcast_ref::<BooleanArray>()
        .filter(|array| index < array.len() && !array.is_null(index))
        .map(|array| array.value(index))
        .ok_or_else(bad)?;
    Ok((positive, repair))
}
