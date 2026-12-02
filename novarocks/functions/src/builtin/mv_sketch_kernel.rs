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
//! Bounded native exchange and readback of exact Trino sketch payloads.
use super::mv_sketch_owner::MvSketchKernel;
use crate::aggregate_scalar::BinaryResultBuilder;
use crate::kernel_control::{compile_failure, internal, invalid};
use crate::*;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float64Array, Int64Array, StructArray,
    builder::{BooleanBuilder, Int64Builder},
};
use novarocks_type_contract::{CompilePhase, PureCompileControl};
use std::{alloc::Layout, sync::Arc};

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

#[derive(Clone, Debug)]
pub(crate) struct MvSketchTransition {
    pub(super) contract: Arc<ScalarCallContract>,
    pub(super) program: AggregateSketchProgram,
    pub(super) signed: bool,
    pub(super) accuracy: Option<u64>,
}

impl PreparedScalarKernel for MvSketchTransition {
    fn contract(&self) -> &Arc<ScalarCallContract> {
        &self.contract
    }

    fn supports_scalar_broadcast(&self, _: usize) -> bool {
        true
    }

    fn instance_retained_upper_bound(&self) -> usize {
        std::mem::size_of::<MvSketchTransitionInstance>()
    }

    fn instance_inline_allocation_bytes(&self) -> usize {
        std::mem::size_of::<MvSketchTransitionInstance>()
    }

    fn create_instance(&self) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        Err(invalid(
            "MV sketch transition requires its scalar allocation host",
        ))
    }

    fn create_instance_with_allocator(
        &self,
        host: Option<Arc<dyn AggregateStateAllocator>>,
    ) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        let host = host
            .filter(|host| host.opaque_allocation_host().is_some())
            .ok_or_else(|| invalid("MV sketch transition requires its scalar allocation host"))?;
        Ok(Box::new(MvSketchTransitionInstance {
            prepared: self.clone(),
            host,
        }))
    }
}

struct MvSketchTransitionInstance {
    prepared: MvSketchTransition,
    host: Arc<dyn AggregateStateAllocator>,
}

impl ScalarKernelInstance for MvSketchTransitionInstance {
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        if !std::ptr::eq(input.contract(), self.prepared.contract.as_ref()) {
            return Err(invalid(
                "MV sketch transition received a foreign selected contract",
            ));
        }
        let arguments = input.arguments();
        let state_arguments = if self.prepared.accuracy.is_some() {
            let (_, state_arguments) = arguments
                .split_last()
                .ok_or_else(|| invalid("MV sketch transition lacks its selected accuracy"))?;
            state_arguments
        } else {
            arguments
        };
        let accuracy_index = if self.prepared.signed { 6 } else { 5 };
        let (old, delta, old_rows, retracted_rows, new_rows) =
            match (state_arguments, self.prepared.signed) {
                ([old, delta, old_rows, retracted_rows, _witness], false) => {
                    (*old, *delta, *old_rows, *retracted_rows, None)
                }
                ([old, delta, old_rows, retracted_rows, new_rows, _witness], true) => {
                    (*old, *delta, *old_rows, *retracted_rows, Some(*new_rows))
                }
                _ => return Err(invalid("MV sketch transition lacks its selected lanes")),
            };
        let bad = || KernelFailure::from_domain(AggregateStateInconsistency::IncompatibleSketch);
        let rows = input.selection();
        let mut output = BinaryResultBuilder::new();
        let mut repairs = self
            .prepared
            .signed
            .then(|| BooleanBuilder::with_capacity(rows.len()));
        control.checkpoint(0)?;
        for (ordinal, row) in rows.iter().enumerate() {
            control.checkpoint(1)?;
            verify_accuracy(
                arguments,
                accuracy_index,
                self.prepared.accuracy,
                ordinal,
                row,
            )?;
            let (positive, repair) = signed_payload(delta, ordinal, row)?;
            let retracted = optional_count(retracted_rows, ordinal, row)?.ok_or_else(bad)?;
            if !self.prepared.signed && (retracted != 0 || repair) {
                return Err(KernelFailure::from_domain(
                    AggregateStateInconsistency::UnexpectedSketchRetraction,
                ));
            }
            let old_payload = optional_payload(old, ordinal, row)?;
            let prior_rows = optional_count(old_rows, ordinal, row)?;
            match (prior_rows, old_payload) {
                (None, None) => {}
                (Some(i), Some(_)) if i > 0 => {}
                _ => return Err(bad()),
            }
            let prior = prior_rows.unwrap_or(0);
            if !(0..=prior).contains(&retracted) {
                return Err(KernelFailure::from_domain(
                    AggregateStateInconsistency::ExcessRetraction {
                        required: retracted,
                        available: prior,
                    },
                ));
            }
            if repair && retracted == 0 {
                return Err(bad());
            }
            let next = new_rows
                .map(|arg| optional_count(arg, ordinal, row))
                .transpose()?
                .flatten();
            if self.prepared.signed && next.is_none_or(|count| count < prior - retracted) {
                return Err(bad());
            }
            let mut state = self
                .prepared
                .program
                .create_state(Arc::clone(&self.host), old_payload, control)
                .map_err(maintenance_failure)?;
            state
                .merge_insertions(positive, control)
                .map_err(maintenance_failure)?;
            if repair {
                // Both input formats are verified. The empty sketch is a
                // typed placeholder until the exact repaired group is chosen.
                drop(state);
                state = self
                    .prepared
                    .program
                    .create_state(Arc::clone(&self.host), None, control)
                    .map_err(maintenance_failure)?;
            }
            if next == Some(0) && !repair {
                // A disappearing group with only NULL retractions must
                // already have held the ordinary empty sketch.
                let AggregateMaintenanceUpdate::Ready(empty) =
                    state.finish(control).map_err(maintenance_failure)?
                else {
                    return Err(bad());
                };
                if empty.estimate != 0 {
                    return Err(bad());
                }
                output.append_value(empty.encoded.value(0))?;
            } else {
                state
                    .append_encoded(&mut output, control)
                    .map_err(maintenance_failure)?;
            }
            if let Some(repairs) = repairs.as_mut() {
                repairs.append_value(repair);
            }
        }
        control.checkpoint(0)?;
        let payload = finish_payloads(&mut output)?;
        let result = match (repairs, self.prepared.contract.result_type().data_type()) {
            (Some(mut repairs), arrow_schema::DataType::Struct(fields)) => {
                let row = StructArray::try_new(
                    fields.clone(),
                    vec![payload, Arc::new(repairs.finish())],
                    None,
                )
                .map_err(|_| internal("MV sketch transition returned a foreign ROW layout"))?;
                Arc::new(row) as ArrayRef
            }
            (None, arrow_schema::DataType::BinaryView) => payload,
            _ => return Err(internal("MV sketch transition lost its selected result")),
        };
        SelectedValues::try_new(
            rows,
            self.prepared.contract.result_type().data_type(),
            result,
            Box::default(),
        )
        .map_err(|_| internal("MV sketch transition returned a different selected layout"))
    }
}

fn optional_count(
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    row: usize,
) -> Result<Option<i64>, KernelFailure> {
    let index = argument.value_row(ordinal, row);
    let array = argument
        .array()
        .as_any()
        .downcast_ref::<Int64Array>()
        .filter(|array| index < array.len())
        .ok_or_else(|| {
            KernelFailure::from_domain(AggregateStateInconsistency::IncompatibleSketch)
        })?;
    Ok((!array.is_null(index)).then(|| array.value(index)))
}

fn optional_payload(
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    row: usize,
) -> Result<Option<&[u8]>, KernelFailure> {
    optional_payload_at(argument.array(), argument.value_row(ordinal, row))
}

#[derive(Clone, Debug)]
pub(crate) struct MvSketchRequireBinary {
    pub(super) contract: Arc<ScalarCallContract>,
    pub(super) program: AggregateSketchProgram,
    pub(super) accuracy: Option<u64>,
}

impl PreparedScalarKernel for MvSketchRequireBinary {
    fn contract(&self) -> &Arc<ScalarCallContract> {
        &self.contract
    }

    fn supports_scalar_broadcast(&self, _: usize) -> bool {
        true
    }

    fn instance_retained_upper_bound(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn instance_inline_allocation_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn create_instance(&self) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        Ok(Box::new(self.clone()))
    }
}

impl ScalarKernelInstance for MvSketchRequireBinary {
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        if !std::ptr::eq(input.contract(), self.contract.as_ref()) {
            return Err(invalid(
                "MV sketch repair output received a foreign selected contract",
            ));
        }
        let chosen = match (input.arguments(), self.accuracy) {
            ([chosen, _], None) | ([chosen, _, _], Some(_)) => *chosen,
            _ => {
                return Err(invalid(
                    "MV sketch repair output lacks its selected payload",
                ));
            }
        };
        let rows = input.selection();
        let mut output = BinaryResultBuilder::new();
        control.checkpoint(0)?;
        for (ordinal, row) in rows.iter().enumerate() {
            verify_accuracy(input.arguments(), 2, self.accuracy, ordinal, row)?;
            let payload = input_payload(chosen, ordinal, row)?;
            self.program
                .estimate_encoded(payload, control)
                .map_err(maintenance_failure)?;
            output.append_value(payload)?;
        }
        control.checkpoint(0)?;
        SelectedValues::try_new(
            rows,
            self.contract.result_type().data_type(),
            finish_payloads(&mut output)?,
            Box::default(),
        )
        .map_err(|_| internal("MV sketch repair output changed its selected layout"))
    }
}

#[derive(Clone, Debug)]
pub(crate) struct MvSketchFinish {
    pub(super) contract: Arc<ScalarCallContract>,
    pub(super) program: AggregateSketchProgram,
    pub(super) accuracy: Option<u64>,
}

impl PreparedScalarKernel for MvSketchFinish {
    fn contract(&self) -> &Arc<ScalarCallContract> {
        &self.contract
    }
    fn supports_scalar_broadcast(&self, _: usize) -> bool {
        true
    }
    fn invocation_resource_profile(&self) -> Option<ScalarInvocationResourceProfile> {
        Some(ScalarInvocationResourceProfile::primitive_builder(
            crate::scalar_resources::PrimitiveBuilderOutput::Int64,
            false,
        ))
    }
    fn instance_retained_upper_bound(&self) -> usize {
        std::mem::size_of::<Self>()
    }
    fn instance_inline_allocation_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
    fn create_instance(&self) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        Ok(Box::new(self.clone()))
    }
}

impl ScalarKernelInstance for MvSketchFinish {
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        if !std::ptr::eq(input.contract(), self.contract.as_ref()) {
            return Err(invalid(
                "MV sketch finalizer received a foreign selected contract",
            ));
        }
        let [payload, ..] = input.arguments() else {
            return Err(invalid("MV sketch finalizer lacks its selected payload"));
        };
        let rows = input.selection();
        Layout::array::<i64>(rows.len()).map_err(|_| KernelFailure::ResourceExhausted)?;
        control.checkpoint(0)?;
        let mut values = Int64Builder::with_capacity(rows.len());
        for (ordinal, row) in rows.iter().enumerate() {
            verify_accuracy(input.arguments(), 2, self.accuracy, ordinal, row)?;
            let encoded = input_payload(*payload, ordinal, row)?;
            values.append_value(
                self.program
                    .estimate_encoded(encoded, control)
                    .map_err(maintenance_failure)?,
            );
        }
        control.checkpoint(0)?;
        SelectedValues::try_new(
            rows,
            self.contract.result_type().data_type(),
            Arc::new(values.finish()),
            Box::default(),
        )
        .map_err(|_| internal("MV sketch finalizer returned a different selected layout"))
    }
}
